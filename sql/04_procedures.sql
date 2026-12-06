
-- Procedure 1: KPI summary
CREATE PROCEDURE analytics.usp_get_fraud_summary
    @start_date    DATE = NULL,
    @end_date      DATE = NULL,
    @category_name VARCHAR(100) = NULL
AS
BEGIN
    SELECT
        COUNT(*)           AS total_txns,
        SUM(f.is_fraud)    AS fraud_txns,
        CAST(100.0 * SUM(f.is_fraud) / NULLIF(COUNT(*), 0) AS DECIMAL(5,2)) AS fraud_rate_pct,
        CAST(SUM(f.amt) AS DECIMAL(18,2))       AS total_amount,
        CAST(SUM(CASE WHEN f.is_fraud = 1 THEN f.amt ELSE 0 END) AS DECIMAL(18,2)) AS fraud_loss,
        CAST(100.0 * SUM(CASE WHEN f.is_fraud = 1 AND f.is_night = 1 THEN 1 ELSE 0 END)
             / NULLIF(SUM(f.is_fraud), 0) AS DECIMAL(5,2))   AS pct_of_fraud_at_night
    FROM gold.fact_transactions f
    JOIN gold.dim_date d     ON d.date_key = f.date_key
    JOIN gold.dim_category c ON c.category_key = f.category_key
    WHERE (@start_date IS NULL OR d.[date] >= @start_date)
      AND (@end_date IS NULL OR d.[date] <= @end_date)
      AND (@category_name IS NULL OR c.category_name = @category_name);
END;

-- Procedure 2: investigator worklist
CREATE PROCEDURE analytics.usp_get_high_risk_cards
    @TopN         INT = 20,
    @MinFraudTxns INT = 3
AS
BEGIN
    SELECT TOP (@TopN)
        c.card_key,
        LEFT(c.card_id, 8)     AS card_ref,
        COUNT(*)               AS total_txns,
        SUM(f.is_fraud)        AS fraud_txns,
        CAST(SUM(CASE WHEN f.is_fraud = 1 THEN f.amt ELSE 0 END) AS DECIMAL(18,2)) AS fraud_loss,
        MAX(CASE WHEN f.is_fraud = 1 THEN f.trans_ts END)        AS last_fraud_time
    FROM gold.fact_transactions f
    JOIN gold.dim_card c ON c.card_key = f.card_key
    GROUP BY c.card_key, c.card_id
    HAVING SUM(f.is_fraud) >= @MinFraudTxns
    ORDER BY fraud_loss DESC;
END;

-- Procedure 3: reload warehouse from lakehouse
CREATE PROCEDURE analytics.usp_refresh_gold
AS
BEGIN
    TRUNCATE TABLE gold.fact_transactions;
    TRUNCATE TABLE gold.dim_card;
    TRUNCATE TABLE gold.dim_category;
    TRUNCATE TABLE gold.dim_merchant;
    TRUNCATE TABLE gold.dim_location;
    TRUNCATE TABLE gold.dim_date;

    INSERT INTO gold.dim_card     SELECT * FROM lh_fraudlens.gold.dim_card;
    INSERT INTO gold.dim_category SELECT * FROM lh_fraudlens.gold.dim_category;
    INSERT INTO gold.dim_merchant SELECT * FROM lh_fraudlens.gold.dim_merchant;
    INSERT INTO gold.dim_location SELECT * FROM lh_fraudlens.gold.dim_location;
    INSERT INTO gold.dim_date     SELECT * FROM lh_fraudlens.gold.dim_date;
    INSERT INTO gold.fact_transactions SELECT * FROM lh_fraudlens.gold.fact_transactions;

    SELECT 'fact_transactions' AS table_name, COUNT(*) AS row_count FROM gold.fact_transactions
    UNION ALL SELECT 'dim_card',     COUNT(*) FROM gold.dim_card
    UNION ALL SELECT 'dim_category', COUNT(*) FROM gold.dim_category
    UNION ALL SELECT 'dim_merchant', COUNT(*) FROM gold.dim_merchant
    UNION ALL SELECT 'dim_location', COUNT(*) FROM gold.dim_location
    UNION ALL SELECT 'dim_date',     COUNT(*) FROM gold.dim_date;
END;
