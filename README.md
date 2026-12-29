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

The three notebooks run in order as one Databricks job. The tests run in GitHub Actions on every push. The logic is in `src/loans.py`, so it can be tested without Databricks.

## Problems in the data and how they are handled

- **Headers change between SEC releases.** They come from filers' own labels, so fair value can move to another column while the old one stays empty. Each field has a list of known sources, and the run stops if a file has positions but no fair value.
- **One position can appear several times.** Filings repeat holdings per valuation level and add earlier figures. The pipeline keeps the row with the fewest XBRL dimensions and only the current period.
- **Funds amend filings.** The latest filing for a fund and period replaces the earlier one.
- **Rates may be filed in different units.** 5.75 percent as 0.0575, 5.75 or 575 all become 0.0575.

No row is silently dropped: each one is kept or has a reason in `row_status`.

## Results

Run on 29 December 2026 on Databricks Free Edition with three SEC releases:

| Rows | Count |
|---|---|
| Read into bronze | 474,094 |
| Kept as positions (177 funds) | 152,818 |
| Left out: earlier comparative period | 142,045 |
| Left out: subtotal without identifier | 113,502 |
| Left out: no fair value | 64,327 |
| Left out: replaced by an amended filing | 827 |
| Left out: duplicate context | 575 |

The first run also showed that marks mean nothing for credit lines that are hardly drawn. One loan with a cost of 854 dollars came out at minus 51 times its cost. The mark history now only uses loans with a cost of at least 100,000 dollars and a mark between 0 and 3.

**Check against a published figure.** For Blue Owl Capital Corp at 30 June 2026, `gold_fund_period` gives a loan book of 12,160.55 million dollars. The four debt lines in the company's [published results](https://www.blueowlcapitalcorporation.com/investors/news-events/press-releases/detail/94/blue-owl-capital-corporation-announces-june-30-2026) add up to the same amount (10,937.849 + 674.223 + 377.224 + 171.254). Only this one fund was compared.

## Known limits

- A loan is matched over time by its exact text in the filing. If a fund rewords it, the history breaks, so most positions have no earlier mark to compare with.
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
