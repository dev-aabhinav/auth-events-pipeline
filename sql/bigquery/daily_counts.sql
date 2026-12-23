-- Rows per day in the BigQuery copy, for `python -m pipeline bigquery-check`.
-- {table} is filled in by the code from validated settings (a table name can't
-- be a query parameter). The date filter is required: the table is created
-- with require_partition_filter, so a query without it is rejected instead of
-- scanning (and billing) every partition.
SELECT event_date, COUNT(*) AS row_count
FROM `{table}`
WHERE event_date BETWEEN @start_date AND @end_date
GROUP BY event_date
ORDER BY event_date
