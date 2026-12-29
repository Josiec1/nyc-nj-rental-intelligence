import pandas as pd
import pytest

from include import zip_areas

TRACTS = "\ufeff" + "\n".join(
    [
        "OID_ZCTA5_20|GEOID_ZCTA5_20|GEOID_TRACT_20|NAMELSAD_TRACT_20|AREALAND_PART",
        "1|11201|36047000100|1|500",
        "1|11201|36047000200|2|0",
        "|" + "|36047000300|3|900",
        "2|10583|36119000100|1|700",
    ]
)


def test_keeps_real_overlaps_in_nyc_only():
    df = zip_areas.parse(TRACTS, "nyc_tract")
    assert df.to_dict("records") == [
        {
            "zip_code": "11201",
            "geoid": "36047000100",
            "area_type": "nyc_tract",
            "overlap_land_m2": 500,
        }
    ]


def test_keeps_leading_zero_of_nj_zip_codes():
    text = "GEOID_ZCTA5_20|GEOID_COUSUB_20|AREALAND_PART\n07030|3401732250|3000"
    assert zip_areas.parse(text, "nj_municipality")["zip_code"].tolist() == ["07030"]


def test_validate_rejects_a_file_with_too_few_areas():
    with pytest.raises(ValueError, match="2,200 NYC tracts"):
        zip_areas.validate(pd.DataFrame(zip_areas.parse(TRACTS, "nyc_tract")))
