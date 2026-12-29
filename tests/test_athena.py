import pytest

from include import athena


def test_partitioned_table_uses_projection():
    sql = athena.create_table_sql("nj_crime", "my-bucket")
    assert "PARTITIONED BY (`report_year` int)" in sql
    assert "LOCATION 's3://my-bucket/clean/nj_crime/'" in sql
    assert "'projection.report_year.range'='2006,2040'" in sql


def test_plain_table_has_no_partition():
    sql = athena.create_table_sql("nyc_tract_to_nta", "my-bucket")
    assert "(`geoid` string, `nta_code` string)" in sql
    assert "PARTITIONED" not in sql
    assert "TBLPROPERTIES" not in sql


class FakeAthena:
    def __init__(self, *states):
        self.states = list(states)

    def start_query_execution(self, **_):
        return {"QueryExecutionId": "1"}

    def get_query_execution(self, **_):
        status = {"State": self.states.pop(0), "StateChangeReason": "table not found"}
        return {"QueryExecution": {"Status": status, "Statistics": {"DataScannedInBytes": 7}}}

    def get_query_results(self, **_):
        return {"ResultSet": {"Rows": [{"Data": [{"VarCharValue": "n"}]}, {"Data": [{}]}]}}


def test_run_waits_until_the_query_is_done():
    client = FakeAthena("QUEUED", "RUNNING", "SUCCEEDED")
    assert athena.run(client, "b", "SELECT 1", wait=0) == ([["n"], [""]], 7)


def test_run_reports_why_a_query_failed():
    with pytest.raises(RuntimeError, match="table not found"):
        athena.run(FakeAthena("FAILED"), "b", "SELECT 1", wait=0)
