CREATE VIEW analytics.vw_fraud_by_state AS
SELECT
    l.[state],
    COUNT(*)                                                    AS total_txns,
    SUM(f.is_fraud)                                             AS fraud_txns,
    CAST(100.0 * SUM(f.is_fraud) / COUNT(*) AS DECIMAL(5,2))    AS fraud_rate_pct,
    CAST(SUM(CASE WHEN f.is_fraud = 1 THEN f.amt ELSE 0 END) AS DECIMAL(18,2)) AS fraud_loss
FROM gold.fact_transactions f
JOIN gold.dim_location l ON l.location_key = f.location_key
GROUP BY l.[state];

GO