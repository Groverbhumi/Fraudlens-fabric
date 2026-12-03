# Notebooks

PySpark notebooks for the FraudLens project, exported from Microsoft Fabric with their outputs.
They run in order, either manually or through the pipeline `pl_fraudlens_master`.

| Order | Notebook | Layer | What it does |
|---|---|---|---|
| 1 | `nb_01_bronze_ingest` | Bronze | Reads the raw CSV files and loads them unchanged into `bronze.transactions` (1,852,394 rows) |
| 2 | `nb_02_silver_transform` | Silver | Casts data types, removes duplicates, masks the card number, adds time, age, amount and distance features, writes `silver.transactions` |
| 3 | `nb_03_gold_model` | Gold | Builds the star schema: five dimension tables and `fact_transactions` |
| 4 | `nb_04_data_quality` | Quality | Runs 21 automated checks across layers and stops the pipeline if any fail |

All tables live in one lakehouse (`lh_fraudlens`), with `bronze`, `silver` and `gold` schemas.
