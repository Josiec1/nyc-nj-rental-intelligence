import openpyxl
import pandas as pd
import pytest

from include import nj_crime

CENSUS = pd.DataFrame(
    [
        ("3401732250", "Hoboken city, Hudson County, New Jersey"),
        ("3400120290", "Egg Harbor township, Atlantic County, New Jersey"),
        ("3400120350", "Egg Harbor City city, Atlantic County, New Jersey"),
        ("3401351000", "City of Orange township, Essex County, New Jersey"),
        ("3402706610", "Boonton town, Morris County, New Jersey"),
        ("3402706640", "Boonton township, Morris County, New Jersey"),
    ],
    columns=["geoid", "name"],
)


@pytest.mark.parametrize(
    ("county", "agency", "geoid"),
    [
        ("Hudson", "HOBOKEN PD", "3401732250"),
        ("Atlantic", "EGG HARBOR TWP PD", "3400120290"),
        ("Atlantic", "EGG HARBOR CITY PD", "3400120350"),
        ("Essex", "ORANGE PD", "3401351000"),
        ("Morris", "BOONTON PD", "3402706610"),
        ("Morris", "BOONTON TWP PD", "3402706640"),
        ("Essex", "HOBOKEN PD", None),  # right name, wrong county
    ],
)
def test_find_town(county, agency, geoid):
    assert nj_crime.find_town(county, agency, nj_crime.town_index(CENSUS)) == geoid


def make_report(path, county_total, extra_agency="HUDSON CO SHERIFF'S DEPT", population=0):
    book = openpyxl.Workbook()
    book.active.title = "DocumentMap"
    sheet = book.create_sheet("Hudson")
    sheet.append(["CURRENT DATE", "INDEX CRIMES BY COUNTY FOR JAN - 2024 TO DEC - 2024"])
    sheet.append(["ORINumber", "Agency", "Population"])
    sheet.append(["NJ0090500", "HOBOKEN PD", 55632])
    sheet.append([None, "Number of Offenses", None, 1, 1, 36, 70, 68, 894, 60, 1130, 4])
    sheet.append(["NJ0090000", extra_agency, population])
    sheet.append([None, "Number of Offenses", None, 0, 0, 0, 1, 0, 0, 0, 1, 12])
    sheet.append(["County Totals - Hudson County"])
    sheet.append([None, "Number of Offenses", None, *county_total])
    book.save(path)
    return path


GOOD_TOTAL = [1, 1, 36, 71, 68, 894, 60, 1131]


def test_only_town_police_is_kept_with_months(tmp_path):
    agencies = nj_crime.parse(make_report(tmp_path / "r.xlsx", GOOD_TOTAL), 2024)
    towns = nj_crime.transform(agencies, CENSUS)
    assert len(agencies) == 2
    assert towns["geoid"].tolist() == ["3401732250"]
    assert towns["total"].tolist() == [1130]
    assert towns["months_reported"].tolist() == [4]


def test_parse_fails_when_county_total_differs(tmp_path):
    path = make_report(tmp_path / "r.xlsx", [*GOOD_TOTAL[:-1], 9999])
    with pytest.raises(ValueError, match="add up"):
        nj_crime.parse(path, 2024)


def test_parse_fails_on_the_wrong_year(tmp_path):
    with pytest.raises(ValueError, match="not the full-year report for 2023"):
        nj_crime.parse(make_report(tmp_path / "r.xlsx", GOOD_TOTAL), 2023)


def test_unknown_town_fails_instead_of_disappearing(tmp_path):
    path = make_report(tmp_path / "r.xlsx", GOOD_TOTAL, "NEWTOWN PD", 500)
    with pytest.raises(ValueError, match="NEWTOWN PD"):
        nj_crime.transform(nj_crime.parse(path, 2024), CENSUS)


def test_former_town_is_skipped_only_without_offenses():
    row = ["Camden", "NJ0042900", "PINE VALLEY BORO PD", 11, *[0] * 8, 12]
    hoboken = ["Hudson", "NJ0090500", "HOBOKEN PD", 55632, *[0] * 7, 5, 12]
    columns = ["county", "agency_ori", "agency_name", "agency_population", *nj_crime.COUNTS]
    agencies = pd.DataFrame([row, hoboken], columns=[*columns, "months_reported"])
    assert len(nj_crime.transform(agencies, CENSUS)) == 1

    agencies.loc[0, "total"] = 3
    with pytest.raises(ValueError, match="PINE VALLEY"):
        nj_crime.transform(agencies, CENSUS)
