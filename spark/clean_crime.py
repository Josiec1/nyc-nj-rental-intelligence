"""Spark job: clean NYPD complaints and find the neighborhood of each one.

Reads   raw complaints (Parquet, all text) and neighborhood boundaries (GeoJSON)
Writes  complaints/      one row per complaint, partitioned by report_year
        by_neighborhood/ counts per neighborhood and month
        metrics.json     row counts, checked by the Airflow DAG before publishing

spark-submit spark/clean_crime.py --raw DIR --boundaries FILE --out DIR
"""

import argparse
import json
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

RAW_COLUMNS = [
    "cmplnt_num",
    "rpt_dt",
    "cmplnt_fr_dt",
    "cmplnt_fr_tm",
    "boro_nm",
    "addr_pct_cd",
    "ky_cd",
    "ofns_desc",
    "law_cat_cd",
    "prem_typ_desc",
    "latitude",
    "longitude",
]


def clean(raw: DataFrame) -> DataFrame:
    """Set types and turn placeholders and impossible values into nulls."""
    text = raw.select(
        *[
            F.when(~F.trim(c).isin("", "(null)"), F.trim(c)).alias(c)  # else null
            for c in RAW_COLUMNS
        ]
    )
    # try_cast gives null for a value that does not fit, instead of stopping the job
    df = text.select(
        F.col("cmplnt_num").alias("complaint_id"),
        F.expr("try_cast(left(rpt_dt, 10) as date)").alias("report_date"),
        F.expr("try_cast(left(cmplnt_fr_dt, 10) as date)").alias("occurred_date"),
        F.col("cmplnt_fr_tm").alias("occurred_time"),
        F.initcap("boro_nm").alias("borough"),
        F.expr("try_cast(addr_pct_cd as int)").alias("precinct"),
        F.expr("try_cast(ky_cd as int)").alias("offense_code"),
        F.col("ofns_desc").alias("offense"),
        F.lower("law_cat_cd").alias("category"),
        F.col("prem_typ_desc").alias("premises"),
        F.expr("try_cast(latitude as double)").alias("latitude"),
        F.expr("try_cast(longitude as double)").alias("longitude"),
    )
    # Typing errors such as the year 1016, or a crime reported before it happened
    possible = (F.year("occurred_date") >= 1950) & (F.col("occurred_date") <= F.col("report_date"))
    in_nyc = F.col("latitude").between(40.4, 41.0) & F.col("longitude").between(-74.3, -73.6)
    return (
        df.withColumn("occurred_date", F.when(possible, F.col("occurred_date")))
        .withColumn("in_nyc", F.coalesce(in_nyc, F.lit(False)))
        .withColumn("latitude", F.when(F.col("in_nyc"), F.col("latitude")))
        .withColumn("longitude", F.when(F.col("in_nyc"), F.col("longitude")))
        .drop("in_nyc")
    )


def deduplicate(df: DataFrame) -> DataFrame:
    """Keep the most recently reported row per complaint. The other columns break ties,
    so that every run keeps the same row."""
    others = [c for c in df.columns if c not in ("complaint_id", "report_date")]
    order = [F.col("report_date").desc_nulls_last(), *[F.col(c).asc_nulls_last() for c in others]]
    rank = F.row_number().over(Window.partitionBy("complaint_id").orderBy(*order))
    return df.withColumn("rank", rank).where("rank = 1").drop("rank")


def locate(points: DataFrame, features: list[dict]) -> DataFrame:
    """(latitude, longitude) -> nta_code, with a point-in-polygon test.

    The boundaries are small, so every Spark worker gets a full copy (a broadcast join)
    and builds a spatial index. The index narrows each point down to a few candidate
    polygons before the exact test.
    """
    shared = points.sparkSession.sparkContext.broadcast(features)

    def find(batches):
        import numpy as np
        import pandas as pd
        import shapely
        from shapely.geometry import shape

        codes = np.array([f["properties"]["nta2020"] for f in shared.value], dtype=object)
        tree = shapely.STRtree([shape(f["geometry"]) for f in shared.value])
        for batch in batches:
            where = shapely.points(batch["longitude"], batch["latitude"])
            point, polygon = tree.query(where, predicate="intersects")
            # A point exactly on a border touches two polygons: keep the first code
            hits = pd.DataFrame({"point": point, "nta_code": codes[polygon]})
            hits = hits.sort_values(["point", "nta_code"]).drop_duplicates("point")
            batch["nta_code"] = (
                hits.set_index("point")["nta_code"].reindex(range(len(batch))).values
            )
            yield batch

    return points.mapInPandas(find, "latitude double, longitude double, nta_code string")


def add_neighborhood(df: DataFrame, features: list[dict]) -> DataFrame:
    """The police move each location to a nearby corner or mid-block point, so many
    complaints share the same coordinates. Test each location once, then join back."""
    locations = df.select("latitude", "longitude").where("latitude is not null").distinct()
    return df.join(locate(locations, features), ["latitude", "longitude"], "left")


def by_neighborhood(df: DataFrame) -> DataFrame:
    def count_of(category):
        return F.count(F.when(F.col("category") == category, 1))

    return (
        df.where("nta_code is not null")
        .groupBy("nta_code", F.trunc("report_date", "month").alias("month"))
        .agg(
            count_of("felony").alias("felonies"),
            # Inside homes the victims are mostly residents, so this rate per resident is
            # fair even where many visitors come during the day
            F.count(
                F.when(
                    (F.col("category") == "felony") & F.col("premises").startswith("RESIDENCE"), 1
                )
            ).alias("home_felonies"),
            count_of("misdemeanor").alias("misdemeanors"),
            count_of("violation").alias("violations"),
            F.count("*").alias("total"),
        )
    )


def run(spark: SparkSession, raw_dir: str, boundaries: str, out_dir: str) -> dict:
    started = time.time()
    features = json.loads(Path(boundaries).read_text())["features"]
    raw = spark.read.option("basePath", raw_dir).parquet(raw_dir)

    complaints = add_neighborhood(deduplicate(clean(raw)), features)
    (
        complaints.withColumn("report_year", F.year("report_date"))
        .repartition("report_year")  # one file per year instead of hundreds of small ones
        .write.mode("overwrite")
        .partitionBy("report_year")
        .parquet(f"{out_dir}/complaints")
    )

    # Read the result back, so that the counts describe what was really written
    written = spark.read.parquet(f"{out_dir}/complaints")
    by_neighborhood(written).coalesce(1).sort("nta_code", "month").write.mode("overwrite").parquet(
        f"{out_dir}/by_neighborhood"
    )
    summary = written.agg(
        F.count("*").alias("rows_written"),
        F.count_if(F.col("latitude").isNull()).alias("without_coordinates"),
        F.count_if(F.col("latitude").isNotNull() & F.col("nta_code").isNull()).alias(
            "outside_neighborhoods"
        ),
        F.count_if(F.col("report_date").isNull()).alias("without_report_date"),
        F.count_if(F.col("occurred_date").isNull()).alias("without_occurred_date"),
        F.countDistinct("nta_code").alias("neighborhoods"),
        F.countDistinct("latitude", "longitude").alias("different_locations"),
    ).first()
    rows_read = raw.count()
    counted = spark.read.parquet(f"{out_dir}/by_neighborhood").agg(F.sum("total")).first()[0]
    return {
        "rows_read": rows_read,
        "duplicates_removed": rows_read - summary["rows_written"],
        **summary.asDict(),
        "rows_in_neighborhood_counts": counted,
        "minutes": round((time.time() - started) / 60, 1),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    for name in ("raw", "boundaries", "out"):
        parser.add_argument(f"--{name}", required=True)
    args = parser.parse_args()

    session = (
        SparkSession.builder.appName("clean_crime")
        .config("spark.sql.session.timeZone", "America/New_York")
        .config("spark.sql.shuffle.partitions", 32)  # the default of 200 is for clusters
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("WARN")
    metrics = run(session, args.raw, args.boundaries, args.out)
    Path(args.out, "metrics.json").write_text(json.dumps(metrics, indent=2))
    print(json.dumps(metrics, indent=2))
    session.stop()
