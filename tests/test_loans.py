import datetime as dt

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src import loans


@pytest.fixture(scope="session")
def spark():
    # Databricks serverless runs in ANSI mode, where a bad cast is an error, so the tests do too.
    s = (SparkSession.builder.master("local[2]").config("spark.sql.ansi.enabled", True)
         .config("spark.sql.shuffle.partitions", 2).config("spark.ui.enabled", False).getOrCreate())
    yield s
    s.stop()


HEADER = ["adsh", "cik", "name", "ddate", "form", "filed", "period", "Investment, Identifier Axis",
          "Investment Type Axis", "Fair Value Hierarchy and NAV Axis", "Investment Owned, Fair Value",
          "Initial fair value of Investment", "Investment Owned, Cost", "Investment, Basis Spread, Variable Rate",
          "Investment Maturity Date"]


def row(adsh="A1", cik="1", ddate="06/30/2026", form="10-Q", filed="08/10/2026", period="06/30/2026",
        ident="Acme, First Lien Term Loan", type_="", level="", fv="95", fv2="", cost="100", spread="0.0575", mat="2029-06-30"):
    return [adsh, cik, "Fund " + cik, ddate, form, filed, period, ident, type_, level, fv, fv2, cost, spread, mat]


def bronze(spark, tmp_path, rows, source="2026_08_bdc.zip", header=HEADER):
    path = tmp_path / f"{source}.tsv"
    path.write_text("\n".join("\t".join(r) for r in [header, *rows]) + "\n", encoding="utf-8")
    df = loans.read_soi(spark, str(path), source)
    assert df.count() == loans.count_rows(str(path))
    return df


def statuses(df):
    return {r["row_status"]: r["count"] for r in loans.label_rows(df).groupBy("row_status").count().collect()}


def test_column_names_are_valid_for_delta():
    assert loans.clean_name("Investment, Basis Spread, Variable Rate") == "investment_basis_spread_variable_rate"


def test_fair_value_survives_a_renamed_header(spark, tmp_path):
    df = bronze(spark, tmp_path, [row(fv="", fv2="95")])
    assert loans.to_positions(loans.label_rows(df)).first()["fair_value"] == 95


def test_every_row_gets_the_right_status(spark, tmp_path):
    df = bronze(spark, tmp_path, [
        row(), row(ident=""), row(ident="B loan", fv=""), row(ddate="12/31/2025"),
        row(level="Level 3 [Member]", fv="40"),
    ])
    assert statuses(df) == {"kept": 1, "subtotal_without_identifier": 1, "no_fair_value": 1,
                            "comparative_period": 1, "duplicate_context": 1}
    assert loans.to_positions(loans.label_rows(df)).first()["fair_value"] == 95


def test_amended_filing_replaces_the_original(spark, tmp_path):
    df = bronze(spark, tmp_path, [row(), row(adsh="A2", form="10-Q/A", filed="09/01/2026", fv="80")])
    kept = loans.to_positions(loans.label_rows(df)).collect()
    assert [(r["adsh"], r["fair_value"]) for r in kept] == [("A2", 80)]
    assert statuses(df)["superseded_filing"] == 1


def test_same_filing_in_two_releases_counts_once(spark, tmp_path):
    df = loans.union_all([bronze(spark, tmp_path, [row()]), bronze(spark, tmp_path, [row()], "2026_09_bdc.zip")])
    assert statuses(df) == {"kept": 1, "duplicate_context": 1}


@pytest.mark.parametrize("text, expected", [
    ("06/30/2026", dt.date(2026, 6, 30)), ("6/5/2026", dt.date(2026, 6, 5)), ("2026-06-30", dt.date(2026, 6, 30)),
    ("20260630", dt.date(2026, 6, 30)), ("2026-06", dt.date(2026, 6, 30)), ("2026-02-31", None), ("various", None), ("", None),
])
def test_dates(spark, text, expected):
    df = spark.createDataFrame([(text,)], "x string")
    assert loans.with_date(df, "d", F.col("x")).first()["d"] == expected


@pytest.mark.parametrize("filed, expected", [("0.0575", 0.0575), ("5.75", 0.0575), ("575", 0.0575), ("n/a", None)])
def test_spreads_end_up_as_fractions(spark, tmp_path, filed, expected):
    value = loans.to_positions(loans.label_rows(bronze(spark, tmp_path, [row(spread=filed)]))).first()["spread"]
    assert value == (None if expected is None else pytest.approx(expected))


def test_falling_streak_and_reset(spark, tmp_path):
    periods = ["03/31/2025", "06/30/2025", "09/30/2025", "12/31/2025", "03/31/2026"]
    marks = ["1000000", "950000", "900000", "920000", "910000"]
    df = bronze(spark, tmp_path, [row(adsh=f"A{i}", ddate=p, period=p, fv=m, cost="1000000") for i, (p, m) in enumerate(zip(periods, marks))])
    loans.to_positions(loans.label_rows(df)).createOrReplaceTempView("p")
    out = spark.sql(loans.MARK_HISTORY_SQL.format(positions="p")).orderBy("period_end").collect()
    assert [r["periods_falling"] for r in out] == [0, 1, 2, 0, 1]


def test_barely_drawn_credit_lines_are_left_out_of_history(spark, tmp_path):
    df = bronze(spark, tmp_path, [row(fv="-43817", cost="854"), row(ident="Beta, First Lien", fv="950000", cost="1000000")])
    loans.to_positions(loans.label_rows(df)).createOrReplaceTempView("p")
    out = spark.sql(loans.MARK_HISTORY_SQL.format(positions="p")).collect()
    assert [r["identifier"] for r in out] == ["Beta, First Lien"]


def test_fund_totals_leave_out_equity(spark, tmp_path):
    df = bronze(spark, tmp_path, [row(), row(ident="Beta, Second Lien", fv="50", spread="0.08"), row(ident="Beta, Common Stock", fv="999")])
    loans.to_positions(loans.label_rows(df)).createOrReplaceTempView("p")
    r = spark.sql(loans.FUND_PERIOD_SQL.format(positions="p")).first()
    assert (r["loans"], r["fair_value"], r["mark"]) == (2, 145, 0.725)
    assert r["weighted_spread"] == pytest.approx((95 * 0.0575 + 50 * 0.08) / 145)


def test_unknown_header_stops_the_run(spark, tmp_path):
    header = [h.replace("Investment Owned, Fair Value", "New SEC label") for h in HEADER]
    df = bronze(spark, tmp_path, [row()], header=header)
    labelled = loans.label_rows(df)
    with pytest.raises(ValueError, match="fair_value_found_in_every_file"):
        loans.raise_on_failure(loans.silver_checks(df, labelled, loans.to_positions(labelled)))
