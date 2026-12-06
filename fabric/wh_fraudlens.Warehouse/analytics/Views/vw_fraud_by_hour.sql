CREATE VIEW analytics.vw_fraud_by_hour AS
SELECT
    f.trans_hour,
    COUNT(*)                                                    AS total_txns,
    SUM(f.is_fraud)                                             AS fraud_txns,
    CAST(100.0 * SUM(f.is_fraud) / COUNT(*) AS DECIMAL(5,2))    AS fraud_rate_pct
FROM gold.fact_transactions f
GROUP BY f.trans_hour;

GO