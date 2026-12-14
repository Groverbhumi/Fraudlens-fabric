# Data

Simulated credit card transactions (`fraudTrain.csv` and `fraudTest.csv`), 1,852,394 rows from Jan 2019 to Dec 2020, from the Kaggle dataset "Credit Card Transactions Fraud Detection Dataset".

The files are about 500 MB, so they are not stored in this repository. To reproduce the project, download them from Kaggle and upload them to `Files/landing/transactions/` in the Fabric lakehouse `lh_fraudlens`.

Card numbers are replaced by a SHA-256 hash in the Silver layer, and names, addresses and dates of birth are dropped.
