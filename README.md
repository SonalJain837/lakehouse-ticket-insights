# Lakehouse Ticket Insights

A PySpark pipeline that turns raw support ticket exports into trusted weekly metrics and a short written summary. It uses bronze, silver and gold layers, stores tables in Delta format, and includes a Databricks Asset Bundle.

A portfolio project with fictional data. The pipeline is tested on open-source Spark with Delta. The bundle configuration is included but has not been deployed to a Databricks workspace yet.

![Weekly report showing that late delivery replies rose](docs/report.png)

## How it works

```mermaid
flowchart LR
  F[JSON exports] --> B[(Bronze: every line as received)]
  B --> C{Quality checks}
  C -- fail --> Q[(Quarantine with reasons)]
  C -- pass --> S[(Silver: one clean row per ticket)]
  S --> G[(Gold: daily and weekly metrics)]
  G --> L[Written summary]
  L --> V{Every figure in the data?}
  V -- no --> T[Template summary]
  V -- yes --> R[HTML report]
  T --> R
```

## Design decisions

| Decision | Reason |
|---|---|
| Bronze keeps the original line | Bad data can be reprocessed after a rule is fixed. |
| Bad rows go to quarantine with every reason | Nothing disappears silently. |
| The job stops above 10% bad rows | A broken export never replaces good tables. |
| Files replace their own date partition | Running a day twice does not count tickets twice. |
| Customer email is dropped at silver | Reports and the model never see it. |
| Claude receives totals only | Lower cost, and no customer data leaves the platform. |
| Each figure in the summary is looked up in the data | Text with a figure that is not in the data is replaced by a template. |

## Run it

You need Python 3.11 or later and Java 17 or 21.

```bash
pip install -e ".[local]"
ticket-insights --demo
```

This creates two weeks of fictional exports, builds the tables in `data/lakehouse`, and writes `data/report.html`. Use `--format parquet` if your network cannot download the Delta library. Set `ANTHROPIC_API_KEY` to have Claude write the summary.

## Tests

```bash
pip install -e ".[local,dev]"
pytest
```

They cover each quality rule, repeated runs, new files arriving, broken exports, and summaries with invented figures. CI runs them on both Delta and Parquet. The Claude client is tested with stubbed responses, not live calls.

## Databricks

`databricks.yml` and `resources/job.yml` define a daily serverless job that reads and writes a Unity Catalog volume.

```bash
databricks bundle validate
databricks bundle deploy --var volume=/Volumes/<catalog>/<schema>/<volume>
```

## Limits

- Silver and gold are rebuilt on each run, which is simple and correct for this size. Large volumes would need incremental merges.
- The figure check confirms that a number exists in the data. It does not confirm that the sentence around it uses the number correctly.

## Stack

Python, PySpark, Delta Lake, Databricks Asset Bundles, Claude API, GitHub Actions
