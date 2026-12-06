# SQL scripts

T-SQL scripts for the warehouse `wh_fraudlens`, to run in order:

1. `01_schema_creation.sql`: creates the `gold` and `analytics` schemas
2. `02_table_creation.sql`: loads the Gold tables from the lakehouse
3. `03_views.sql`: analytical views for fraud by category, hour, month and state
4. `04_procedures.sql`: stored procedures for KPI summary, high-risk cards and refresh
5. `05_tests.sql`: queries that validate the results
