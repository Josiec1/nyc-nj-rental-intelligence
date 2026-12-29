import io

import pyarrow.parquet as pq
import pytest

from include import nypd


def test_add_months_crosses_years():
    assert nypd.add_months("2025-12", 1) == "2026-01"
    assert nypd.add_months("2026-01", -1) == "2025-12"
    assert nypd.add_months("2026-02", -14) == "2024-12"


def test_first_run_is_a_full_backfill():
    months = nypd.months_to_load(None, "2026-09")
    assert months[0] == "2006-01"
    assert months[-1] == "2026-09"
    assert len(months) == 249


def test_later_run_loads_new_months_plus_lookback():
    months = nypd.months_to_load("2026-06", "2026-09")
    assert months == ["2026-04", "2026-05", "2026-06", "2026-07", "2026-08", "2026-09"]


def test_nothing_new_still_reloads_lookback():
    assert nypd.months_to_load("2026-09", "2026-09") == ["2026-07", "2026-08", "2026-09"]


def test_group_by_year():
    assert nypd.group_by_year(["2025-11", "2025-12", "2026-01"]) == [
        ["2025-11", "2025-12"],
        ["2026-01"],
    ]


def test_historic_wins_when_both_datasets_have_the_month():
    assert nypd.pick_dataset("2025-12", "2025-12") == nypd.HISTORIC
    assert nypd.pick_dataset("2026-01", "2025-12") == nypd.CURRENT


class FakeResponse:
    ok = True

    def __init__(self, text="", data=None):
        self.text, self._data = text, data

    def json(self):
        return self._data


class FakeSession:
    """Serves `rows` rows in pages, and reports `count` rows at the source."""

    def __init__(self, rows, count):
        self.rows, self.count = rows, count

    def get(self, url, params, timeout):
        if url.endswith(".json"):
            return FakeResponse(data=[{"n": str(self.count)}])
        start = params["$offset"]
        ids = range(start, min(start + params["$limit"], self.rows))
        lines = [f"{i},2026-01-05T00:00:00,,,(null),040,,NA,FELONY,,," for i in ids]
        return FakeResponse("\n".join([",".join(nypd.COLUMNS), *lines]))


def test_fetch_month_reads_every_page_once():
    df = nypd.fetch_month(FakeSession(5, 5), nypd.CURRENT, "2026-01", page_size=2)
    assert list(df["cmplnt_num"]) == ["0", "1", "2", "3", "4"]


def test_fetch_month_fails_when_rows_are_missing():
    with pytest.raises(RuntimeError, match="downloaded 4 rows, but the source has 5"):
        nypd.fetch_month(FakeSession(4, 5), nypd.CURRENT, "2026-01", page_size=2)


def test_fetch_month_fails_on_an_empty_month():
    with pytest.raises(RuntimeError, match="no rows"):
        nypd.fetch_month(FakeSession(0, 0), nypd.CURRENT, "2026-01")


def test_text_is_kept_as_received():
    df = nypd.fetch_month(FakeSession(1, 1), nypd.CURRENT, "2026-01")
    row = pq.read_table(io.BytesIO(nypd.to_parquet_bytes(df))).to_pylist()[0]
    assert row["addr_pct_cd"] == "040"
    assert row["boro_nm"] == "(null)"
    assert row["ofns_desc"] == "NA"
    assert row["latitude"] is None
