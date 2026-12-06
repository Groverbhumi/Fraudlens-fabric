--fraud by category

CREATE VIEW analytics.vw_fraud_by_category AS
SELECT
    c.category_name,
    COUNT(*)    AS total_txns,
    SUM(f.is_fraud)       AS fraud_txns,
    CAST(100.0 * SUM(f.is_fraud) / COUNT(*) AS DECIMAL(5,2))    AS fraud_rate_pct,
    CAST(SUM(CASE WHEN f.is_fraud = 1 THEN f.amt ELSE 0 END) AS DECIMAL(18,2)) AS fraud_loss
FROM gold.fact_transactions f
JOIN gold.dim_category c ON c.category_key = f.category_key
GROUP BY c.category_name;

--fraud by hour
CREATE VIEW analytics.vw_fraud_by_hour AS
SELECT
    f.trans_hour,
    COUNT(*)   AS total_txns,
    SUM(f.is_fraud)    AS fraud_txns,
    CAST(100.0 * SUM(f.is_fraud) / COUNT(*) AS DECIMAL(5,2))    AS fraud_rate_pct
FROM gold.fact_transactions f
GROUP BY f.trans_hour;

--monthly trend
CREATE VIEW analytics.vw_fraud_monthly_trend AS
SELECT
    d.[year], d.month_number, d.month_name,
    COUNT(*)     AS total_txns,
    SUM(f.is_fraud)     AS fraud_txns,
    CAST(100.0 * SUM(f.is_fraud) / COUNT(*) AS DECIMAL(5,2))    AS fraud_rate_pct,
    CAST(SUM(CASE WHEN f.is_fraud = 1 THEN f.amt ELSE 0 END) AS DECIMAL(18,2)) AS fraud_loss
FROM gold.fact_transactions f
JOIN gold.dim_date d ON d.date_key = f.date_key
GROUP BY d.[year], d.month_number, d.month_name;

--fraud by state
CREATE VIEW analytics.vw_fraud_by_state AS
SELECT
    l.[state],
    COUNT(*)     AS total_txns,
    SUM(f.is_fraud)     AS fraud_txns,
    CAST(100.0 * SUM(f.is_fraud) / COUNT(*) AS DECIMAL(5,2))    AS fraud_rate_pct,
    CAST(SUM(CASE WHEN f.is_fraud = 1 THEN f.amt ELSE 0 END) AS DECIMAL(18,2)) AS fraud_loss
FROM gold.fact_transactions f
JOIN gold.dim_location l ON l.location_key = f.location_key
GROUP BY l.[state];
