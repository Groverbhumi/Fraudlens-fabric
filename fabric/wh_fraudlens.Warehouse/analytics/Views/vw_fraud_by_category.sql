CREATE VIEW analytics.vw_fraud_by_category AS
SELECT
    c.category_name,
    COUNT(*)                                                    AS total_txns,
    SUM(f.is_fraud)                                             AS fraud_txns,
    CAST(100.0 * SUM(f.is_fraud) / COUNT(*) AS DECIMAL(5,2))    AS fraud_rate_pct,
    CAST(SUM(CASE WHEN f.is_fraud = 1 THEN f.amt ELSE 0 END) AS DECIMAL(18,2)) AS fraud_loss
FROM gold.fact_transactions f
JOIN gold.dim_category c ON c.category_key = f.category_key
GROUP BY c.category_name;

GO