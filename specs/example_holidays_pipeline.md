# Example: Public Holidays ETL Pipeline

This spec filters a public holidays dataset to just US holidays, selects a few columns, cleans them up, and deduplicates.

---

## Source

- **workspace:** `Fabric-ai`
- **lakehouse:** `ai_agent`
- **schema:** `dbo`
- **table:** `publicholidays`

---

## Sink

- **table:** `publicholidays_us_clean`
- **write_mode:** `overwrite`

---

## Transformations

- **filter:** `countryRegionCode == "US"`
- **select_columns:** `holidayName`, `date`, `isPaidTimeOff`
- **rename_column:** `holidayName` -> `holiday_name`
- **cast_type:** `date` -> `date`
- **deduplicate:** columns `[holiday_name, date]`, keep `first`

---

## Data Quality Rules

- **not_null:** `holiday_name`
- **not_null:** `date`
- **row_count:** min 1

---

## Schedule

- **Frequency:** `daily`
- **Cron Expression:** `0 6 * * *`
- **Timezone:** `Asia/Kolkata`
