"""Transforms for SEC BDC schedule-of-investments data. No Databricks calls in here, so it can be tested locally."""
import csv
import re

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# The SEC takes column headers from filers' XBRL labels, and they change between releases.
# First non-empty source wins. Names are as they look after clean_name().
FIELD_SOURCES = {
    "fair_value": [
        "investment_owned_fair_value",
        "initial_fair_value_of_investment",
        "investments_fair_value_disclosure",
        "investments",
    ],
    "cost": ["investment_owned_cost", "adjusted_cost_basis"],
    "principal": ["investment_owned_balance_principal_amount"],
    "spread": ["investment_basis_spread_variable_rate"],
    "interest_rate": ["investment_interest_rate"],
    "pik_rate": ["investment_interest_rate_paid_in_kind"],
}
INDUSTRY_SOURCES = ["industry_sector_axis", "investment_industry_sector_extensible_enumeration"]
RATE_FIELDS = {"spread", "interest_rate", "pik_rate"}


# ---------- bronze ----------
def clean_name(name: str) -> str:
    """'Investment, Identifier Axis' -> 'investment_identifier_axis'. Delta rejects spaces and commas."""
    return re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")


def clean_columns(df: DataFrame) -> DataFrame:
    seen, names = {}, []
    for col in df.columns:
        base = clean_name(col) or "unnamed"
        seen[base] = seen.get(base, 0) + 1
        names.append(base if seen[base] == 1 else f"{base}_{seen[base]}")
    return df.toDF(*names)


def read_soi(spark, path: str, source_file: str) -> DataFrame:
    """Read one soi.tsv with every column as text, so nothing is lost before silver."""
    df = (
        spark.read.option("header", True).option("sep", "\t").option("multiLine", True)
        .option("quote", '"').option("escape", '"').option("encoding", "UTF-8").csv(path)
    )
    return clean_columns(df).withColumn("source_file", F.lit(source_file))


def count_rows(path: str) -> int:
    """Independent row count, used to check that Spark read the whole file."""
    csv.field_size_limit(10**9)
    with open(path, encoding="utf-8", newline="") as f:
        return sum(1 for row in csv.reader(f, delimiter="\t") if row) - 1


def union_all(frames: list) -> DataFrame:
    out = frames[0]
    for df in frames[1:]:
        out = out.unionByName(df, allowMissingColumns=True)
    return out


# ---------- silver ----------
def _text(df, name):
    """Column as trimmed text, or null when this release does not have it."""
    if name not in df.columns:
        return F.lit(None).cast("string")
    value = F.trim(F.col(name))
    return F.when(value != "", value)


def _first_text(df, names):
    return F.coalesce(*[_text(df, n) for n in names])


def parse_date(col):
    """Accept 06/30/2026, 2026-06-30, 20260630 and 2026-06 (read as month end). Anything else is null."""
    us = r"^(\d{1,2})/(\d{1,2})/(\d{4})"
    iso = r"^(\d{4})-?(\d{2})-?(\d{2})"
    month = r"^(\d{4})-(\d{2})$"

    def build(pattern, y, m, d):
        parts = F.concat_ws(
            "-", F.regexp_extract(col, pattern, y),
            F.lpad(F.regexp_extract(col, pattern, m), 2, "0"),
            F.lpad(F.regexp_extract(col, pattern, d), 2, "0") if d else F.lit("01"),
        )
        return parts

    iso_text = (
        F.when(col.rlike(us), build(us, 3, 1, 2))
        .when(col.rlike(month), build(month, 1, 2, None))
        .when(col.rlike(iso), build(iso, 1, 2, 3))
    )
    parsed = F.expr("try_cast(_d AS DATE)")
    return iso_text, parsed, col.rlike(month)


def with_date(df, name, source):
    iso_text, parsed, is_month = parse_date(source)
    return (
        df.withColumn("_m", is_month).withColumn("_d", iso_text)
        .withColumn(name, F.when(F.col("_m"), F.last_day(parsed)).otherwise(parsed))
        .drop("_d", "_m")
    )


def normalise_rate(name):
    """Most filers tag 5.75% as 0.0575, some as 5.75, a few as 575 basis points."""
    c = F.col(name)
    return F.when(F.abs(c) >= 100, c / 10000).when(F.abs(c) >= 1, c / 100).otherwise(c)


def classify_seniority(text):
    t = F.lower(F.coalesce(text, F.lit("")))
    return (
        F.when(t.rlike(r"second lien|2nd lien|second-lien"), "second_lien")
        .when(t.rlike(r"first lien|1st lien|first-lien|unitranche|first out|last out"), "first_lien")
        .when(t.rlike(r"subordinated|mezzanine|unsecured"), "subordinated_or_unsecured")
        .when(t.rlike(r"common|preferred|warrant|equity|\bunits?\b|membership interest|partnership interest"), "equity")
        .when(t.rlike(r"term loan|revolv|delayed draw|\bloans?\b|\bnotes?\b|\bdebt\b|senior secured|\bbonds?\b"), "debt_unspecified")
        .otherwise("unknown")
    )


def label_rows(bronze: DataFrame) -> DataFrame:
    """Type every bronze row and give it one row_status. Only 'kept' rows are positions."""
    axis_cols = [c for c in bronze.columns if c.endswith("_axis") or c.endswith("_extensible_enumeration")]
    df = bronze.withColumn("dimension_count", sum((_text(bronze, c).isNotNull().cast("int") for c in axis_cols), F.lit(0)))
    identifier = _text(bronze, "investment_identifier_axis")
    df = df.withColumn("identifier", identifier)
    for field, sources in FIELD_SOURCES.items():
        df = df.withColumn("_raw", _first_text(bronze, sources))
        df = df.withColumn(f"n_{field}", F.expr("try_cast(_raw AS DOUBLE)")).drop("_raw")
        if field in RATE_FIELDS:
            df = df.withColumn(f"n_{field}", normalise_rate(f"n_{field}"))
    df = with_date(df, "data_date", _text(bronze, "ddate"))
    df = with_date(df, "period_date", _text(bronze, "period"))
    df = with_date(df, "filed_date", _text(bronze, "filed"))
    df = with_date(df, "maturity_date", _text(bronze, "investment_maturity_date"))
    df = df.withColumn("period_end", F.last_day(F.coalesce("period_date", "data_date")))
    member = r"\s*\[Member\]\s*$"
    df = df.withColumn("investment_type", F.regexp_replace(_text(bronze, "investment_type_axis"), member, ""))
    df = df.withColumn("industry", F.regexp_replace(_first_text(bronze, INDUSTRY_SOURCES), member, ""))
    df = df.withColumn("seniority", classify_seniority(F.concat_ws(" ", "investment_type", "identifier")))

    basic = (
        F.when(F.col("identifier").isNull(), "subtotal_without_identifier")
        .when(F.col("n_fair_value").isNull(), "no_fair_value")
        .when(F.col("period_end").isNull() | F.col("data_date").isNull(), "no_date")
        .when(F.abs(F.datediff("data_date", "period_end")) > 15, "comparative_period")
        .otherwise("candidate")
    )
    df = df.withColumn("_basic", basic)

    # An amended filing replaces the earlier one for the same fund and period.
    filing = Window.partitionBy("cik", "period_end", "_basic").orderBy(F.desc("filed_date"), F.desc("adsh"))
    # One position can appear in several XBRL contexts. The one with the fewest dimensions is the total.
    context = Window.partitionBy("adsh", "period_end", "identifier", "_basic").orderBy(
        F.asc("dimension_count"), F.desc("source_file"), F.desc("n_fair_value"), F.desc("n_cost"))
    df = df.withColumn("_filing_rank", F.dense_rank().over(filing)).withColumn("_context_rank", F.row_number().over(context))
    return df.withColumn(
        "row_status",
        F.when(F.col("_basic") != "candidate", F.col("_basic"))
        .when(F.col("_filing_rank") > 1, "superseded_filing")
        .when(F.col("_context_rank") > 1, "duplicate_context")
        .otherwise("kept"),
    ).drop("_basic", "_filing_rank", "_context_rank")


def to_positions(labelled: DataFrame) -> DataFrame:
    return labelled.where("row_status = 'kept'").select(
        F.sha2(F.concat_ws("|", "cik", "identifier"), 256).alias("position_id"),
        F.col("cik").alias("fund_cik"), F.col("name").alias("fund_name"), "period_end", "identifier",
        "investment_type", "seniority", "industry",
        F.col("n_principal").alias("principal"), F.col("n_cost").alias("cost"), F.col("n_fair_value").alias("fair_value"),
        F.when(F.col("n_cost") > 0, F.col("n_fair_value") / F.col("n_cost")).alias("mark"),
        F.col("n_spread").alias("spread"), F.col("n_interest_rate").alias("interest_rate"), F.col("n_pik_rate").alias("pik_rate"),
        "maturity_date", "adsh", "form", "filed_date", "source_file",
    )


# ---------- gold ----------
FUND_PERIOD_SQL = """
SELECT fund_cik, max(fund_name) AS fund_name, period_end,
       count(*) AS loans,
       sum(fair_value) AS fair_value,
       sum(cost) AS cost,
       sum(CASE WHEN cost > 0 THEN fair_value END) / sum(CASE WHEN cost > 0 THEN cost END) AS mark,
       sum(CASE WHEN spread IS NOT NULL THEN spread * fair_value END)
         / nullif(sum(CASE WHEN spread IS NOT NULL THEN fair_value END), 0) AS weighted_spread,
       sum(CASE WHEN mark < 0.9 THEN fair_value ELSE 0 END) / nullif(sum(fair_value), 0) AS share_marked_below_90,
       sum(CASE WHEN pik_rate > 0 THEN fair_value ELSE 0 END) / nullif(sum(fair_value), 0) AS share_paying_in_kind
FROM {positions}
WHERE seniority NOT IN ('equity', 'unknown')
GROUP BY fund_cik, period_end
"""

# A credit line that is hardly drawn has a cost near zero, so fair value / cost explodes (one loan came out at -51).
# History therefore only uses loans with a real amount drawn and a mark between 0 and 3.
MIN_COST = 100_000

# Streaks: a new group starts whenever the mark did not fall, then we count inside the group.
MARK_HISTORY_SQL = f"""
WITH ordered AS (
  SELECT position_id, fund_cik, fund_name, identifier, seniority, period_end, cost, fair_value, mark,
         lag(mark) OVER (PARTITION BY position_id ORDER BY period_end) AS previous_mark
  FROM {{positions}}
  WHERE cost >= {MIN_COST} AND mark BETWEEN 0 AND 3 AND seniority NOT IN ('equity', 'unknown')
), grouped AS (
  SELECT *, sum(CASE WHEN mark < previous_mark THEN 0 ELSE 1 END)
              OVER (PARTITION BY position_id ORDER BY period_end) AS streak_group
  FROM ordered
)
SELECT position_id, fund_cik, fund_name, identifier, seniority, period_end, cost, fair_value, mark, previous_mark,
       mark - previous_mark AS mark_change,
       row_number() OVER (PARTITION BY position_id, streak_group ORDER BY period_end) - 1 AS periods_falling
FROM grouped
"""


# ---------- quality checks ----------
def check(name, failed, critical, detail=""):
    failed = int(failed or 0)
    status = "pass" if failed == 0 else ("fail" if critical else "warn")
    return (name, failed, bool(critical), status, str(detail))


CHECK_SCHEMA = "check_name string, failed_rows long, critical boolean, status string, detail string"


def silver_checks(bronze, labelled, positions):
    results = []
    bronze_rows, labelled_rows = bronze.count(), labelled.count()
    results.append(check("every_bronze_row_has_a_status", abs(bronze_rows - labelled_rows), True, f"{bronze_rows} vs {labelled_rows}"))
    dup = positions.groupBy("position_id", "period_end").count().where("count > 1").count()
    results.append(check("one_row_per_position_and_period", dup, True))
    # Guards against the SEC renaming a header again: files with positions but no fair value anywhere.
    per_file = labelled.where("identifier IS NOT NULL").groupBy("source_file").agg(F.count("n_fair_value").alias("n"))
    results.append(check("fair_value_found_in_every_file", per_file.where("n = 0").count(), True, "update FIELD_SOURCES if this fails"))
    results.append(check("mark_above_300_percent_of_cost", positions.where("mark > 3 AND seniority NOT IN ('equity', 'unknown')").count(), False))
    results.append(check("maturity_before_period_end", positions.where("maturity_date < period_end").count(), False))
    results.append(check("spread_outside_0_to_20_percent", positions.where("spread < 0 OR spread > 0.2").count(), False))
    results.append(check("seniority_unknown", positions.where("seniority = 'unknown'").count(), False))
    return results


def raise_on_failure(results):
    failed = [r[0] for r in results if r[3] == "fail"]
    if failed:
        raise ValueError(f"Critical data quality checks failed: {failed}")
