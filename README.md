# Private Credit Lakehouse

A small Databricks pipeline that turns public SEC filings into a clean, loan-level view of private credit portfolios.

Business development companies (BDCs) lend to private companies and must list every holding in their filings. The SEC publishes those lists as raw files. This project loads them into Delta tables under Unity Catalog and answers two questions:

- How is each fund's loan book valued against cost, and how much of it is marked below 90 percent?
- Which loans have been marked down several periods in a row?

## How it works

| Step | Notebook | Tables |
|---|---|---|
| Bronze | `01_bronze` | `bronze_soi`: every row and column as filed, stored as text |
| Silver | `02_silver` | `silver_soi_labelled`: every row with a status. `silver_positions`: one row per fund, position and period. `dq_results`: log of all checks |
| Gold | `03_gold` | `gold_fund_period`: loan book per fund. `gold_mark_history`: mark per loan with falling streaks |

The three notebooks are meant to run in order as one Databricks job. The logic is in `src/loans.py`, so it can be tested without Databricks.

## Problems in the data and how they are handled

- **Headers change between SEC releases.** They come from filers' own labels, so fair value can move to another column while the old one stays empty. Each field has a list of known sources, and the run stops if a file has positions but no fair value.
- **One position can appear several times.** Filings repeat holdings per valuation level and add earlier figures. The pipeline keeps the row with the fewest XBRL dimensions and only the current period.
- **Funds amend filings.** The latest filing for a fund and period replaces the earlier one.
- **Rates may be filed in different units.** 5.75 percent as 0.0575, 5.75 or 575 all become 0.0575.

No row is silently dropped: each one is kept or has a reason in `row_status`.

## Results

_To be filled in from the output of `03_gold` after a run on real data._

## Known limits

- A loan is matched over time by its exact text in the filing. If a fund rewords it, the history breaks.
- Seniority comes from keywords in that text. Rows that match nothing are `unknown` and left out of the loan tables.
- A rate of 1 or more is read as a percentage, and 100 or more as basis points.
- Values are as filed. Currencies are not converted.
- Tables are rebuilt on every run. That is simple and safe at this size, but it would need incremental loads at a larger one.
- Built for Databricks Free Edition with public data. It is not a production system.

## Run it

1. Clone this repo as a Git folder in Databricks.
2. Run `01_bronze` once. It creates the schema and the `landing` volume, then stops because the volume is empty.
3. Download zips from the [SEC BDC Data Sets](https://www.sec.gov/data-research/sec-markets-data/bdc-data-sets) page and upload them to the volume without renaming them.
4. Run the three notebooks in order, or as a job.

Tests need Java 17: `pip install -r requirements-dev.txt && pytest`

Built with AI assistance (Claude).
