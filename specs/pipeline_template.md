# ETL Pipeline Specification

<!-- 
  This template describes a single ETL (Extract → Transform → Load) job
  for the AI Fabric Pipeline system. Fill in each section below.
  The LLM code-generation agent will read this spec and produce a
  runnable Python script that executes the described pipeline.
-->

---

## Source

<!-- Where the data comes from. All three fields are required. -->

- **Workspace:** `<workspace_name>`          <!-- e.g. Fabric-ai -->
- **Lakehouse:** `<lakehouse_name>`          <!-- e.g. ai_agent -->
- **Table:**     `<source_table_name>`       <!-- e.g. raw_orders -->

---

## Sink

<!-- Where the transformed data lands. -->

- **Table:**      `<destination_table_name>` <!-- e.g. orders_clean -->
- **Write Mode:** `<overwrite | append>`     <!-- overwrite = full replace each run;
                                                  append   = add new rows only -->

---

## Transformations

<!-- 
  Plain-English list of transformations to apply, in order.
  One transformation per line. Supported types:
    • filter   – remove rows matching a condition
    • rename   – rename a column
    • cast     – change a column's data type
    • trim     – strip leading/trailing whitespace from a string column
    • join     – join with another table (specify table, join key, join type)
    • aggregate – group by columns and apply aggregation functions
    • dedup    – remove duplicate rows (specify which columns define uniqueness)
    • derive   – compute a new column from existing ones
    • drop     – remove a column from the output
-->

1. `<transformation_type>` — `<plain-English description>`
2. `<transformation_type>` — `<plain-English description>`
3. …

---

## Schedule

<!-- When and how often this pipeline should run. -->

- **Frequency:** `<one-time | hourly | daily | weekly | cron>`
- **Cron Expression:** `<cron_expr>`   <!-- only if Frequency is "cron", e.g. 0 6 * * * -->
- **Timezone:** `<timezone>`           <!-- e.g. Asia/Kolkata, UTC -->

---

## Data Quality Rules

<!-- 
  Post-load validation checks. If any rule fails, the pipeline should
  log a warning (or abort, depending on severity).
  
  Supported rule types:
    • not_null    – column must have zero null values
    • unique      – column (or column combo) must contain no duplicates
    • row_count   – output row count must be within [min, max]
    • accepted    – column values must be within an allowed set
    • expression  – arbitrary SQL/boolean expression that must hold true
-->

| Rule | Column(s) | Parameters | Severity |
|------|-----------|------------|----------|
| `not_null`  | `<column>` | — | `error` or `warn` |
| `unique`    | `<column>` | — | `error` or `warn` |
| `row_count` | — | min=`<n>`, max=`<n>` | `error` or `warn` |
| `accepted`  | `<column>` | values=`[…]` | `error` or `warn` |

---

## Notes

<!-- Optional: anything the code generator should know — edge cases,
     business context, dependencies on other pipelines, etc. -->

- …
