# ETL Pipeline: Customers → Customers Clean

> Cleans the raw `customers` table — removes rows with null IDs,
> trims whitespace from name fields, and casts dates properly.

---

## Source

- **Workspace:** `Fabric-ai`
- **Lakehouse:** `ai_agent`
- **Table:**     `customers`

---

## Sink

- **Table:**      `customers_clean`
- **Write Mode:** `overwrite`   <!-- full refresh each run -->

---

## Transformations

1. **filter** — Remove all rows where `customer_id` is null
2. **trim** — Strip leading and trailing whitespace from `first_name`
3. **trim** — Strip leading and trailing whitespace from `last_name`
4. **trim** — Strip leading and trailing whitespace from `email`
5. **cast** — Convert `signup_date` from string to `DATE` type (expected format: `YYYY-MM-DD`)
6. **derive** — Create `full_name` by concatenating `first_name` + `' '` + `last_name`
7. **dedup** — Remove duplicate rows based on `customer_id`, keeping the most recent `signup_date`

---

## Schedule

- **Frequency:** `daily`
- **Cron Expression:** `0 6 * * *`   <!-- 6:00 AM every day -->
- **Timezone:** `Asia/Kolkata`

---

## Data Quality Rules

| Rule | Column(s) | Parameters | Severity |
|------|-----------|------------|----------|
| `not_null`  | `customer_id` | — | `error` |
| `not_null`  | `email`       | — | `warn`  |
| `unique`    | `customer_id` | — | `error` |
| `row_count` | —             | min=`1`, max=`10000000` | `error` |

---

## Notes

- The source `customers` table is expected to have columns:
  `customer_id`, `first_name`, `last_name`, `email`, `signup_date`, `status`
- Rows with null `customer_id` are considered corrupt ingestion artifacts and should be dropped entirely
- The `full_name` derived column is used downstream by the customer segmentation pipeline
