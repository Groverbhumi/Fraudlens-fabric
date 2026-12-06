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

GO