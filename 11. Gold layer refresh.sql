USE ROLE SYSADMIN;
USE WAREHOUSE BANKING_WH;
USE DATABASE BANKING_DB;
USE SCHEMA GOLD;

CREATE OR REPLACE PROCEDURE REFRESH_RECONCILIATION()
RETURNS VARCHAR
LANGUAGE PYTHON
RUNTIME_VERSION = '3.12'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'main'
EXECUTE AS OWNER
AS
$$
from snowflake.snowpark.functions import col, sum, count, when, lit

def main(session):

    transactions = session.table(
        "BANKING_DB.SILVER.TRANSACTIONS"
    ).select(
        "TRANSACTION_ID",
        col("AMOUNT").alias("TRANSACTION_AMOUNT"),
        col("CURRENCY").alias("TRANSACTION_CURRENCY")
    )

    settlements = session.table(
        "BANKING_DB.SILVER.SETTLEMENTS"
    )

    settlement_summary = settlements.group_by(
        "TRANSACTION_ID", "CURRENCY"
    ).agg(
        sum(col("AMOUNT")).alias("TOTAL_SETTLED_AMOUNT"),
        count(col("SETTLEMENT_ID")).alias("SETTLEMENT_COUNT")
    ).with_column_renamed(
        "CURRENCY", "SETTLEMENT_CURRENCY"
    )

    ledger = session.table(
        "BANKING_DB.SILVER.LEDGER"
    ).select(
        "TRANSACTION_ID",
        col("POSTED_AMOUNT").alias("LEDGER_AMOUNT"),
        col("CURRENCY").alias("LEDGER_CURRENCY")
    )

    reconciliation = transactions.join(
        settlement_summary, "TRANSACTION_ID", "left"
    ).join(
        ledger, "TRANSACTION_ID", "left"
    )

    final_data = reconciliation.with_column(
        "SETTLEMENT_STATUS",
        when(
            col("TOTAL_SETTLED_AMOUNT").is_null(),
            lit("MISSING SETTLEMENT")
        ).when(
            col("TRANSACTION_CURRENCY") != col("SETTLEMENT_CURRENCY"),
            lit("CURRENCY MISMATCH")
        ).when(
            col("TRANSACTION_AMOUNT") != col("TOTAL_SETTLED_AMOUNT"),
            lit("AMOUNT MISMATCH")
        ).otherwise(lit("MATCHED"))
    ).with_column(
        "LEDGER_STATUS",
        when(
            col("LEDGER_AMOUNT").is_null(),
            lit("MISSING LEDGER")
        ).when(
            col("TRANSACTION_CURRENCY") != col("LEDGER_CURRENCY"),
            lit("CURRENCY MISMATCH")
        ).when(
            col("TRANSACTION_AMOUNT") != col("LEDGER_AMOUNT"),
            lit("AMOUNT MISMATCH")
        ).otherwise(lit("MATCHED"))
    )

    final_data.select(
        "TRANSACTION_ID",
        "TRANSACTION_AMOUNT",
        "TRANSACTION_CURRENCY",
        "SETTLEMENT_CURRENCY",
        "TOTAL_SETTLED_AMOUNT",
        "SETTLEMENT_COUNT",
        "LEDGER_AMOUNT",
        "LEDGER_CURRENCY",
        "SETTLEMENT_STATUS",
        "LEDGER_STATUS"
    ).write.mode("truncate").save_as_table(
        "BANKING_DB.GOLD.TRANSACTION_RECONCILIATION"
    )

    return "Gold reconciliation completed successfully"

$$;

SHOW TASKS IN BANKING_DB.SILVER;

SELECT
    "name",
    "state",
    "predecessors"
FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

--VALIDATION
SELECT *
FROM BANKING_DB.GOLD.TRANSACTION_RECONCILIATION
ORDER BY TRANSACTION_ID;

-- ACTION TRIGGER (DEPENDENCY)
CREATE TASK BANKING_DB.SILVER.REFRESH_GOLD_TASK
WAREHOUSE = BANKING_WH
AFTER BANKING_DB.SILVER.PROCESS_SILVER_TASK
AS
    CALL BANKING_DB.GOLD.REFRESH_RECONCILIATION();

-- END TO END TESTING
SELECT *
FROM BANKING_DB.GOLD.TRANSACTION_RECONCILIATION
WHERE TRANSACTION_ID = 'TX013';

-- TEST DATA MONITOR
SELECT
    NAME,
    STATE,
    SCHEDULED_FROM,
    QUERY_START_TIME,
    COMPLETED_TIME,
    ERROR_MESSAGE
FROM TABLE(
    BANKING_DB.INFORMATION_SCHEMA.TASK_HISTORY(
        RESULT_LIMIT => 20
    )
)
WHERE NAME IN (
    'PROCESS_SILVER_TASK',
    'REFRESH_GOLD_TASK'
)
ORDER BY SCHEDULED_TIME DESC;