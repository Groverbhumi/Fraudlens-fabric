SELECT 'fact_transactions' AS tbl, COUNT(*) AS n FROM gold.fact_transactions
UNION ALL SELECT 'dim_card',     COUNT(*) FROM gold.dim_card
UNION ALL SELECT 'dim_category', COUNT(*) FROM gold.dim_category
UNION ALL SELECT 'dim_merchant', COUNT(*) FROM gold.dim_merchant
UNION ALL SELECT 'dim_location', COUNT(*) FROM gold.dim_location
UNION ALL SELECT 'dim_date',     COUNT(*) FROM gold.dim_date;

EXEC analytics.usp_get_fraud_summary;

EXEC analytics.usp_get_fraud_summary @start_date = '2020-01-01', @end_date = '2020-12-31', @category_name = 'Shopping Net';

EXEC analytics.usp_get_high_risk_cards @TopN = 10, @MinFraudTxns = 5;

EXEC analytics.usp_refresh_gold;
