# FraudLens: Payments Fraud and Loss Analytics on Microsoft Fabric

End-to-end analytics project on **1.85M simulated card transactions**: a Medallion lakehouse (Bronze, Silver, Gold) built with PySpark, orchestrated with a Fabric Data Factory pipeline, served through a Fabric Warehouse (T-SQL views and stored procedures), and delivered as a three-page Power BI report on a Direct Lake semantic model with DAX measures.

**Tools:** Microsoft Fabric, PySpark, T-SQL, Power BI, DAX, Data Factory, Git


## 1. Business problem
A payments risk team needs to answer three questions:
1. **Where is the money being lost?** (size, trend and categories)
2. **When and how does fraud happen?** (time, amount and customer patterns)
3. **Who should investigators look at first?** (merchants and individual cases)

## 2. Key findings
> The data is **simulated**, so these are findings about this dataset, not about a real bank.

| Finding | Evidence |
|---|---|
| Fraud costs **$5.1M** at a **0.52%** rate | 9,651 fraud transactions out of 1,852,394 |
| **Time of day is a strong signal** | 84.6% of fraud occurs between 10pm and 4am; the rate peaks at 2.6% between 10pm and midnight, against about 0.1% for most daytime hours |
| **Transaction size is the strongest signal** | $500+ transactions are 1.2% of volume but have a 21.6% fraud rate and account for 82.7% of fraud loss |
| **Four categories drive 93% of the loss** | Shopping Net alone is 43% |
| **Merchant-level targeting beats card-level** | 139 merchants (20%) run above a 1% fraud rate and account for 72% of fraud loss, while 976 of 999 cards (98%) have at least one fraud, and the top 10 merchants cover only 10% of loss |
| Distance and weekday are weak signals | Average distance 76.3 km for fraud against 76.1 km overall; day-of-week rates only range from 0.40% to 0.64% |
| Lowest month | December 2020, at a 0.18% fraud rate |

## 3. Report preview

### Overview: where is the money being lost?
![Overview page](docs/overview.png)

### Patterns: when and how does fraud happen?
![Patterns page](docs/patterns.png)

### Investigation: who should investigators look at first?
![Investigation page](docs/investigation.png)

## 4. Architecture
![Architecture diagram](docs/architecture.png)

### Pipeline run
![Pipeline run](docs/pl_fraudlens_master_run_succeeded.png)

### Layers

| Layer | What happens |
|---|---|
| **Bronze** | Raw CSVs loaded unchanged (all columns as text) with source file name and load timestamp |
| **Silver** | Types cast, duplicates removed, card number replaced by a SHA-256 hash, personal fields (name, street, date of birth) dropped, and features added: hour, night flag, age and amount bands, customer-to-merchant distance (haversine) |
| **Gold** | Star schema: `fact_transactions` plus `dim_card`, `dim_merchant`, `dim_category`, `dim_location` and `dim_date` |
| **Warehouse** | Gold tables copied into `wh_fraudlens`; analytical views and parameterised stored procedures in the `analytics` schema |
| **Semantic model** | Direct Lake model with five relationships, a marked date table and DAX measures |
| **Report** | Three pages with a shared header, slicers and theme |

### Data quality
`nb_04_data_quality` runs **21 automated checks** and fails the pipeline if any fail: row counts match across Bronze, Silver and Gold, no duplicate transaction IDs, no null timestamps, no non-positive amounts, fraud count preserved end to end, and no null or orphaned keys between the fact table and each dimension. Results are written to `gold.dq_results`.

## 5. SQL layer (`sql/`)
- **Views:** fraud by category, by hour, by month and by state
- **Stored procedures:** `usp_get_fraud_summary` (KPIs with optional date and category filters), `usp_get_high_risk_cards`, `usp_refresh_gold` (reloads the warehouse from the lakehouse)

Totals were reconciled across layers: the SQL summary, the DAX measures and the notebooks all give 1,852,394 transactions, 9,651 frauds and $5,121,413 of fraud loss.

## 6. Semantic model and DAX
Key measures: `Total Transactions`, `Fraud Transactions`, `Fraud Rate %`, `Fraud Loss`, `Avg Fraud Amount`, `Fraud Loss % of Spend`, `Night Fraud Rate %`, `Night Fraud Share %`, `High-Value Fraud Rate %`, `High-Value Loss Share %`, `Peak Hours Fraud Rate %`, `Merchants Above 1%`, `Flagged Merchant Loss Share %`, `Cards With Fraud`, plus time-intelligence measures (`Fraud Rate Prev Month`, `Fraud Rate MoM Change`) and dynamic subtitle measures used on the KPI cards.

## 7. Repository structure

```
Fraudlens-fabric/
├── fabric/        Fabric Git-synced items (lakehouse, notebooks, pipeline, warehouse, semantic model, report)
├── notebooks/     Readable .ipynb exports with outputs
├── sql/           Warehouse scripts: schemas, tables, views, procedures, tests
├── docs/          Report and pipeline screenshots
├── data/          How to obtain the dataset (the data itself is not stored here)
└── Fraudlens Report as PDF.pdf
```

## 8. Data
Simulated credit card transactions, Jan 2019 to Dec 2020 (1,852,394 rows, 999 cards, 693 merchants, 14 categories), from the Kaggle dataset *Credit Card Transactions Fraud Detection Dataset*. The files are about 500 MB, so they are not in this repository. See [data/README.md](data/README.md).


## 9. Notes and limitations
- The data is **simulated**, so the patterns describe this dataset, not real-world fraud.
- Card numbers are **pseudonymised** with SHA-256 hashing (suitable for this project, not strong anonymisation).
- The live report needs an active Fabric capacity. The PDF and the screenshots are the portable versions.

## Author
**Bhumika Grover**: [GitHub](https://github.com/Groverbhumi) | [LinkedIn](https://www.linkedin.com/in/bhumikagrover/)
