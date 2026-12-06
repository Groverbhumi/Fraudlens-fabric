CREATE PROCEDURE analytics.usp_get_fraud_summary
    @start_date    DATE = NULL,
    @end_date      DATE = NULL,
    @category_name VARCHAR(100) = NULL
AS
BEGIN
    SELECT
        COUNT(*)                                                            AS total_txns,
        SUM(f.is_fraud)                                                     AS fraud_txns,
        CAST(100.0 * SUM(f.is_fraud) / NULLIF(COUNT(*), 0) AS DECIMAL(5,2)) AS fraud_rate_pct,
        CAST(SUM(f.amt) AS DECIMAL(18,2))                                   AS total_amount,
        CAST(SUM(CASE WHEN f.is_fraud = 1 THEN f.amt ELSE 0 END) AS DECIMAL(18,2)) AS fraud_loss,
        CAST(100.0 * SUM(CASE WHEN f.is_fraud = 1 AND f.is_night = 1 THEN 1 ELSE 0 END)
             / NULLIF(SUM(f.is_fraud), 0) AS DECIMAL(5,2))                  AS pct_of_fraud_at_night
    FROM gold.fact_transactions f
    JOIN gold.dim_date d     ON d.date_key = f.date_key
    JOIN gold.dim_category c ON c.category_key = f.category_key
    WHERE (@start_date IS NULL OR d.[date] >= @start_date)
      AND (@end_date IS NULL OR d.[date] <= @end_date)
      AND (@category_name IS NULL OR c.category_name = @category_name);
END;

GO