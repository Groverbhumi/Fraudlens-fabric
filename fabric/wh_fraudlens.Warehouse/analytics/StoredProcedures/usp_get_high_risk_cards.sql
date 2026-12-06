CREATE PROCEDURE analytics.usp_get_high_risk_cards
    @TopN         INT = 20,
    @MinFraudTxns INT = 3
AS
BEGIN
    SELECT TOP (@TopN)
        c.card_key,
        LEFT(c.card_id, 8)                                       AS card_ref,
        COUNT(*)                                                 AS total_txns,
        SUM(f.is_fraud)                                          AS fraud_txns,
        CAST(SUM(CASE WHEN f.is_fraud = 1 THEN f.amt ELSE 0 END) AS DECIMAL(18,2)) AS fraud_loss,
        MAX(CASE WHEN f.is_fraud = 1 THEN f.trans_ts END)        AS last_fraud_time
    FROM gold.fact_transactions f
    JOIN gold.dim_card c ON c.card_key = f.card_key
    GROUP BY c.card_key, c.card_id
    HAVING SUM(f.is_fraud) >= @MinFraudTxns
    ORDER BY fraud_loss DESC;
END;

GO