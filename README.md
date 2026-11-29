# Snowflake - Banking Transaction Reconciliation Pipeline 

An end-to-end, event-driven data engineering project that automates the ingestion, transformation and reconciliation of synthetic banking transactions using **Snowflake, Snowpark Python and Medallion Architecture**.
The pipeline compares customer transactions against payment settlements and accounting ledger entries to identify financial discrepancies, support audit reporting and improve data quality.
> All banking records used in this project are synthetic. No real customer, employer or confidential financial data is used.

## Business Problem
Financial institutions receive transaction, settlement and accounting data from multiple independent systems. These records may arrive at different times, contain duplicates or have inconsistent amounts and currencies.
This project provides a centralized data engineering solution to:
- Identify missing settlements and ledger entries.
- Detect transaction amount and currency mismatches.
- Handle duplicate and late-arriving records.
- Aggregate multiple partial settlements.
- Automate incremental data processing.
- Provide secure access to financial reconciliation reports.

## Project Architecture

![Pipeline Architecture](architecture/pipeline_architecture.png)

The project follows the Medallion Architecture:

**Source Systems → Internal Stage → Snowpipe → Bronze → Streams → Silver → Snowpark → Gold → Secure Reporting**
The Bronze-to-Silver layer implements incremental processing, while the Silver-to-Gold layer performs automated financial reconciliation through a dependent Task.

## Technology Stack
| Technology | Purpose |
|---|---|
| Snowflake | Cloud data warehouse |
| SQL | Data transformation and incremental loading |
| Python | Business transformation logic |
| Snowpark | DataFrame-based processing |
| Snowpipe | Automated data ingestion |
| Streams | Change Data Capture (CDC) |
| MERGE | Incremental inserts and updates |
| Stored Procedures | Reusable processing logic |
| Tasks | Automated pipeline orchestration |
| DAG | Dependency-based execution |
| RBAC | Role-based access control |
| Secure Views | Controlled data exposure |
| Secure Data Sharing | Cross-account data sharing configuration |
| GitHub | Version control and documentation |

## Data Sources
| Dataset | Format | Description |
|---|---|---|
| Transactions | CSV | Customer financial transactions |
| Settlements | JSON | Payment processor settlement records |
| Ledger | CSV | Accounting system records |
| Customers | CSV | Customer reference information |
| Countries | CSV | Geographic reference information |

The synthetic dataset incorporates realistic financial data quality scenarios, including duplicate records, missing settlements, partial payments, late-arriving data and currency inconsistencies.

## Pipeline Implementation

### 1. Bronze Layer — Raw Data Ingestion
- Configured Snowflake warehouses, databases and schemas.
- Created internal stages and CSV/JSON file formats.
- Implemented initial batch ingestion using COPY INTO.
- Configured Snowpipe for automated ingestion.
- Stored semi-structured JSON data using the VARIANT data type.
- Captured source filenames and ingestion timestamps.
- Preserved raw records for traceability and troubleshooting.

### 2. Silver Layer — Data Transformation and Quality
- JSON field extraction and data type conversion.
- Data standardization and validation.
- Duplicate removal using ROW_NUMBER and QUALIFY.
- Complex SQL transformations using CTEs, joins and window functions.
- Change Data Capture using Snowflake Streams.
- Incremental loading using MERGE statements.
- Processing of newly arriving records and transaction corrections.
- SQL Stored Procedures with transaction control, COMMIT, ROLLBACK and exception handling.

### 3. Gold Layer — Financial Reconciliation
Implemented business-level transformations using Snowpark Python.
The reconciliation engine combines transaction, settlement and ledger data through:
- DataFrame transformations.
- Conditional business logic.
- Grouping and aggregations.
- Left joins.
- Partial settlement calculations.
- Financial discrepancy identification.

The resulting data is stored in the Gold transaction reconciliation table.

## Financial Reconciliation Rules

| Reconciliation Status | Description |
|---|---|
| MATCHED | Transaction amount and currency match |
| MISSING SETTLEMENT | Corresponding settlement is unavailable |
| MISSING LEDGER | Corresponding accounting entry is unavailable |
| AMOUNT MISMATCH | Transaction and corresponding amounts differ |
| CURRENCY MISMATCH | Transaction and corresponding currencies differ |

Settlement and ledger statuses are calculated independently to identify discrepancies across financial systems.

Orphan settlements can be identified separately and are excluded from the transaction-driven Gold output.

## Automated Pipeline Orchestration

The pipeline uses a Snowflake Task Graph (DAG) to automate processing across the Medallion Architecture.

### Root Task — PROCESS_SILVER_TASK

- Detects pending changes in Bronze Streams.
- Automatically invokes the SQL Stored Procedure.
- Executes MERGE operations.
- Updates the Silver tables incrementally.

### Child Task — REFRESH_GOLD_TASK

- Executes after successful completion of the Silver Task.
- Invokes a Python Stored Procedure.
- Executes Snowpark financial reconciliation logic.
- Refreshes the Gold reporting table.
The complete pipeline processes newly uploaded files without requiring manual execution of transformation queries or Stored Procedures.

## Security and Data Governance

### Role-Based Access Control
Implemented a custom financial analyst role following the principle of least privilege.
- Read-only access to the Gold reconciliation table.
- Restricted access to Bronze and Silver layers.
- Controlled warehouse, database, schema and table privileges.

### Secure Views
Created a secure audit reconciliation view exposing aggregated financial information rather than the complete underlying dataset.

### Secure Data Sharing
Configured a Snowflake Share to expose selected financial reconciliation reports to authorized consumer accounts.
Provider-side Share configuration and access grants have been implemented and verified. External consumer account access has not been tested.

## Pipeline Monitoring
Implemented Task History queries to monitor:
- Automatic Task execution.
- Successful and failed executions.
- Execution start and completion times.
- Processing latency.
- Error messages.
- Conditional Task execution.

## Testing and Validation

| Test Scenario | Result |
|---|---|
| CSV and JSON ingestion | Passed |
| Duplicate settlement removal | Passed |
| Partial settlement aggregation | Passed |
| Incremental record insertion | Passed |
| Existing transaction update | Passed |
| Late-arriving data processing | Passed |
| Stream consumption | Passed |
| SQL Stored Procedure execution | Passed |
| Snowpark Python transformations | Passed |
| Triggered Task execution | Passed |
| Dependency-based Task execution | Passed |
| End-to-end pipeline automation | Passed |
| RBAC access restrictions | Passed |
| Secure Share provider-side configuration | Passed |

## Observed Pipeline Performance

During an end-to-end synthetic-data test, a newly uploaded transaction automatically reached the Gold layer without manual intervention.

| Metric | Observed Performance |
|---|---:|
| Silver Task execution | 4.07 seconds |
| Gold Task execution | 7.41 seconds |
| Total DAG execution | 12.10 seconds |
| End-to-end processing latency | Approximately 20 seconds |

These results represent a small synthetic-data test and are not production-scale performance benchmarks.

## Version Control and Development Workflow
The project follows a structured Git-based development workflow:
- Main branch maintains stable project code.
- Development branch is used for enhancements and testing.
- Changes are tracked through Git commits.
- Pull requests are used to review and integrate changes.
- Automated code validation is planned using GitHub Actions.

## Key Data Engineering Concepts Demonstrated
- Medallion Architecture
- ETL and ELT pipelines
- Structured and semi-structured data processing
- Incremental data loading
- Change Data Capture
- Complex SQL transformations
- Data quality and deduplication
- Transaction management
- Snowpark Python
- Event-driven pipeline orchestration
- Task dependency management
- Pipeline monitoring and troubleshooting
- Role-based access control
- Secure Data Sharing

## Repository Structure
Snowflake-Banking-Reconciliation-Pipeline/
├── 01_environment_setup.sql
├── 02_data_ingestion_internal_stage.sql
├── 03_snowpipe.sql
├── 04_silver_transformations.sql
├── 05_streams.sql
├── 06_merge.sql
├── 07_stored_procedures.sql
├── 08_tasks.sql
├── 09_python_transformations.py
├── 10_gold_layer_refresh.sql
├── 11_rbac.sql
├── 12_secure_data_sharing.sql
├── dataset/
├── architecture/
│   ├── pipeline_architecture.png
│   └── pipeline_architecture.odg
└── README.md
```

## Design Decisions and Limitations
- Snowflake internal stages are used for the working ingestion pipeline.
- Bronze-to-Silver processing is incremental.
- Silver-to-Gold processing currently uses a full reconciliation refresh.
- The reconciliation model assumes one settlement currency and one ledger entry per transaction.
- Invalid records are preserved in Bronze for troubleshooting.
- All datasets are synthetic.
- Production-scale performance has not been benchmarked.

## Future Enhancements
- AWS S3 external stage integration.
- Incremental Gold layer processing.
- Automated data quality alerts.
- Dedicated rejected-record quarantine tables.
- Large-scale performance benchmarking.
- Query optimization and clustering evaluation.
- GitHub Actions CI/CD integration.
- External consumer-side data sharing validation.
- Integration with BI reporting platforms.

## Project Outcome
This project demonstrates a working, automated financial data engineering pipeline using Snowflake's native ingestion, transformation, orchestration, monitoring and security capabilities.
It provides a practical foundation for reliable banking transaction reconciliation, financial discrepancy detection and secure audit reporting.
