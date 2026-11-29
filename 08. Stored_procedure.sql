USE ROLE SYSADMIN;
USE WAREHOUSE BANKING_WH;
USE DATABASE BANKING_DB;
USE SCHEMA SILVER;


CREATE OR REPLACE PROCEDURE PROCESS_SILVER_DATA()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS
$$
BEGIN

    BEGIN TRANSACTION;

    -- 1. TRANSACTIONS

    MERGE INTO BANKING_DB.SILVER.TRANSACTIONS AS t
    USING (
        SELECT
            TRIM(transaction_id) AS transaction_id,
            TRIM(customer_id) AS customer_id,
            amount,
            UPPER(TRIM(currency)) AS currency,
            transaction_ts,
            source_file,
            ingestion_ts
        FROM BANKING_DB.BRONZE.TRANSACTIONS_STREAM
        WHERE METADATA$ACTION = 'INSERT'
            AND NULLIF(TRIM(transaction_id), '') IS NOT NULL
            AND NULLIF(TRIM(customer_id), '') IS NOT NULL
            AND amount > 0
            AND UPPER(TRIM(currency)) IN ('EUR', 'USD')
            AND transaction_ts IS NOT NULL
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY TRIM(transaction_id)
            ORDER BY ingestion_ts DESC
        ) = 1
    ) AS s
    ON t.transaction_id = s.transaction_id
    WHEN MATCHED THEN UPDATE ALL BY NAME
    WHEN NOT MATCHED THEN INSERT ALL BY NAME;


    -- 2. SETTLEMENTS

    MERGE INTO BANKING_DB.SILVER.SETTLEMENTS AS t
    USING (
        WITH transformed_data AS (
            SELECT
                NULLIF(TRIM(RAW_DATA:settlement_id::VARCHAR), '')
                    AS settlement_id,
                NULLIF(TRIM(RAW_DATA:transaction_id::VARCHAR), '')
                    AS transaction_id,
                TRY_TO_DECIMAL(
                    RAW_DATA:payment.amount::VARCHAR, 18, 2
                ) AS amount,
                UPPER(TRIM(RAW_DATA:payment.currency::VARCHAR))
                    AS currency,
                TRY_TO_TIMESTAMP_TZ(
                    RAW_DATA:settled_at::VARCHAR
                ) AS settled_at,
                source_file,
                ingestion_ts
            FROM BANKING_DB.BRONZE.SETTLEMENTS_STREAM
            WHERE METADATA$ACTION = 'INSERT'
                AND NOT COALESCE(
                    IS_NULL_VALUE(RAW_DATA:settlement_id), FALSE)
                AND NOT COALESCE(
                    IS_NULL_VALUE(RAW_DATA:transaction_id), FALSE)
        )
        SELECT *
        FROM transformed_data
        WHERE settlement_id IS NOT NULL
            AND transaction_id IS NOT NULL
            AND amount > 0
            AND currency IN ('EUR', 'USD')
            AND settled_at IS NOT NULL
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY settlement_id
            ORDER BY ingestion_ts DESC
        ) = 1
    ) AS s
    ON t.settlement_id = s.settlement_id
    WHEN MATCHED THEN UPDATE ALL BY NAME
    WHEN NOT MATCHED THEN INSERT ALL BY NAME;


    -- 3. LEDGER

    MERGE INTO BANKING_DB.SILVER.LEDGER AS t
    USING (
        SELECT
            TRIM(ledger_id) AS ledger_id,
            TRIM(transaction_id) AS transaction_id,
            posted_amount,
            UPPER(TRIM(currency)) AS currency,
            posted_ts,
            source_file,
            ingestion_ts
        FROM BANKING_DB.BRONZE.LEDGER_STREAM
        WHERE METADATA$ACTION = 'INSERT'
            AND NULLIF(TRIM(ledger_id), '') IS NOT NULL
            AND NULLIF(TRIM(transaction_id), '') IS NOT NULL
            AND posted_amount > 0
            AND UPPER(TRIM(currency)) IN ('EUR', 'USD')
            AND posted_ts IS NOT NULL
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY TRIM(ledger_id)
            ORDER BY ingestion_ts DESC
        ) = 1
    ) AS s
    ON t.ledger_id = s.ledger_id
    WHEN MATCHED THEN UPDATE ALL BY NAME
    WHEN NOT MATCHED THEN INSERT ALL BY NAME;


    COMMIT;

    RETURN 'Silver processing completed successfully';

EXCEPTION
    WHEN OTHER THEN
        ROLLBACK;
        RAISE;

END;
$$;


--CALL ACTION TRIGGER

CALL BANKING_DB.SILVER.PROCESS_SILVER_DATA();

