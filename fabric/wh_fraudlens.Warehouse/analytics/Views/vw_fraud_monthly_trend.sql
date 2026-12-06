CREATE VIEW analytics.vw_fraud_monthly_trend AS
SELECT
    d.[year], d.month_number, d.month_name,
    COUNT(*)                                                    AS total_txns,
    SUM(f.is_fraud)                                             AS fraud_txns,
    CAST(100.0 * SUM(f.is_fraud) / COUNT(*) AS DECIMAL(5,2))    AS fraud_rate_pct,
    CAST(SUM(CASE WHEN f.is_fraud = 1 THEN f.amt ELSE 0 END) AS DECIMAL(18,2)) AS fraud_loss
FROM gold.fact_transactions f
JOIN gold.dim_date d ON d.date_key = f.date_key
GROUP BY d.[year], d.month_number, d.month_name;

GO