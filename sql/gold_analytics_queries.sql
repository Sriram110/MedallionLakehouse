-- ==============================================================================
-- VoltStream Medallion Lakehouse — Databricks SQL Warehouse (2X-Small) Queries
-- Default catalog/schema: workspace.voltstream
-- ==============================================================================

-- 1. Daily Revenue & Late-Arrival Breakdown by Operator Zone & Tier
SELECT
    event_date,
    operator_zone,
    account_tier,
    charger_type,
    SUM(total_sessions)         AS total_sessions,
    ROUND(SUM(total_kwh), 2)    AS total_kwh,
    ROUND(SUM(gross_revenue), 2) AS gross_revenue,
    SUM(late_arrival_sessions)  AS late_arrival_sessions
FROM workspace.voltstream.gold_daily_revenue_kpis
GROUP BY event_date, operator_zone, account_tier, charger_type
ORDER BY event_date DESC, gross_revenue DESC;

-- 2. Skewed Fleet Concentration & Guest Driver Share (Top 10 Consumers)
SELECT
    customer_id,
    customer_name,
    account_tier,
    fleet_flag,
    lifetime_sessions,
    ROUND(lifetime_kwh, 2)   AS lifetime_kwh,
    ROUND(lifetime_spend, 2) AS lifetime_spend,
    ROUND(
        100.0 * lifetime_sessions / SUM(lifetime_sessions) OVER (),
        2
    ) AS pct_of_all_sessions,
    last_session_ts
FROM workspace.voltstream.gold_fleet_skew_analytics
ORDER BY lifetime_sessions DESC
LIMIT 10;

-- 3. Station Utilization, Carbon Intensity & Max Ingestion Lag SLA
SELECT
    station_id,
    station_name,
    city,
    SUM(session_count)               AS total_sessions,
    ROUND(SUM(total_kwh), 2)         AS total_kwh,
    ROUND(SUM(estimated_carbon_g) / 1000.0, 2) AS estimated_carbon_kg,
    ROUND(MAX(max_ingest_lag_hours), 2)        AS worst_ingest_lag_hours
FROM workspace.voltstream.gold_station_utilization_sla
GROUP BY station_id, station_name, city
ORDER BY total_kwh DESC;

-- 4. SCD Type 2 Audit Timeline (Example Multi-Op Transition + Soft Deletes)
SELECT
    customer_id,
    customer_name,
    account_tier,
    fleet_flag,
    effective_from,
    effective_to,
    is_current,
    is_deleted,
    last_op_seq
FROM workspace.voltstream.silver_customers_scd2
WHERE customer_id IN ('CUST-011', 'CUST-012', 'CUST-020', 'CUST-030')
ORDER BY customer_id, effective_from;

-- 5. Quarantine (Dead-Letter Queue) Root-Cause Summary
SELECT
    source_table,
    batch_id,
    failure_reason,
    COUNT(*) AS quarantined_count
FROM workspace.voltstream.quarantine_records
GROUP BY source_table, batch_id, failure_reason
ORDER BY quarantined_count DESC;

-- 6. Skew Mitigation Benchmarks & Cross-Layer Reconciliation Audit
SELECT
    strategy,
    input_rows,
    num_partitions,
    max_partition_rows,
    median_partition_rows,
    skew_ratio,
    duration_ms
FROM workspace.voltstream.meta_skew_benchmarks
ORDER BY created_at DESC, skew_ratio ASC;

SELECT
    batch_id,
    bronze_rows,
    silver_valid_rows,
    deduped_rows,
    quarantined_rows,
    reconciliation_passed,
    details,
    checked_at
FROM workspace.voltstream.meta_dq_audit
ORDER BY checked_at DESC;
