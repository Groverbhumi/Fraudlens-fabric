CREATE TABLE gold.dim_card     AS SELECT * FROM lh_fraudlens.gold.dim_card;
CREATE TABLE gold.dim_category AS SELECT * FROM lh_fraudlens.gold.dim_category;
CREATE TABLE gold.dim_merchant AS SELECT * FROM lh_fraudlens.gold.dim_merchant;
CREATE TABLE gold.dim_location AS SELECT * FROM lh_fraudlens.gold.dim_location;
CREATE TABLE gold.dim_date     AS SELECT * FROM lh_fraudlens.gold.dim_date;
CREATE TABLE gold.fact_transactions AS SELECT * FROM lh_fraudlens.gold.fact_transactions;
