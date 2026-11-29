USE ROLE SYSADMIN;
USE WAREHOUSE BANKING_WH;
USE DATABASE BANKING_DB;
USE SCHEMA BRONZE;

-- TRANSACTION PIPE 

CREATE PIPE IF NOT EXISTS RAW_TRANSACTIONS_PIPE
AUTO_INGEST = TRUE
AS 
COPY INTO RAW_TRANSACTIONS
FROM
(
SELECT 
$1, $2, $3, $4, $5,
METADATA$FILENAME,
METADATA$START_SCAN_TIME
FROM @BANKING_INTERNAL_STAGE/incoming/transactions
)
FILE_FORMAT = (FORMAT_NAME = 'BANKING_CSV_FORMAT')
ON_ERROR = 'SKIP_FILE';

--SETTLEMENT PIPE 
CREATE PIPE IF NOT EXISTS RAW_SETTLEMENTS_PIPE
AUTO_INGEST = TRUE
AS
COPY INTO RAW_SETTLEMENTS
FROM (
    SELECT
        $1,
        METADATA$FILENAME,
        METADATA$START_SCAN_TIME
    FROM @BANKING_INTERNAL_STAGE/incoming/settlements/
)
FILE_FORMAT = (FORMAT_NAME = 'BANKING_JSON_FORMAT')
ON_ERROR = 'SKIP_FILE';

--LEDGER PIPE
CREATE PIPE IF NOT EXISTS RAW_LEDGER_PIPE
AUTO_INGEST = TRUE
AS
COPY INTO RAW_LEDGER
FROM (
    SELECT
        $1, $2, $3, $4, $5,
        METADATA$FILENAME,
        METADATA$START_SCAN_TIME
    FROM @BANKING_INTERNAL_STAGE/incoming/ledger/
)
FILE_FORMAT = (FORMAT_NAME = 'BANKING_CSV_FORMAT')
ON_ERROR = 'SKIP_FILE';


--VALIDATION
SHOW PIPES IN BANKING_DB.BRONZE;

SELECT SYSTEM$PIPE_STATUS('RAW_TRANSACTIONS_PIPE');

SELECT SYSTEM$PIPE_STATUS('RAW_SETTLEMENTS_PIPE');

SELECT SYSTEM$PIPE_STATUS('RAW_LEDGER_PIPE');


SELECT * FROM TRANSACTIONS_STREAM;

SELECT * FROM SETTLEMENTS_STREAM;

SELECT * FROM LEDGER_STREAM;

--MERGE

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

    FROM TRANSACTIONS_STREAM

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

WHEN MATCHED THEN UPDATE SET
    t.customer_id = s.customer_id,
    t.amount = s.amount,
    t.currency = s.currency,
    t.transaction_ts = s.transaction_ts,
    t.source_file = s.source_file,
    t.ingestion_ts = s.ingestion_ts

WHEN NOT MATCHED THEN INSERT (
    transaction_id,
    customer_id,
    amount,
    currency,
    transaction_ts,
    source_file,
    ingestion_ts
)
VALUES (
    s.transaction_id,
    s.customer_id,
    s.amount,
    s.currency,
    s.transaction_ts,
    s.source_file,
    s.ingestion_ts
);

SELECT COUNT(*) FROM BANKING_DB.SILVER.TRANSACTIONS;

SELECT COUNT(*) FROM TRANSACTIONS_STREAM;

-- LEDGER MERGE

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


-- SETTLEMENT MERGE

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
          AND NOT COALESCE(IS_NULL_VALUE(RAW_DATA:settlement_id), FALSE)
          AND NOT COALESCE(IS_NULL_VALUE(RAW_DATA:transaction_id), FALSE)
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


-- VALIDATION

SELECT COUNT(*) FROM BANKING_DB.SILVER.TRANSACTIONS;
SELECT COUNT(*) FROM BANKING_DB.SILVER.SETTLEMENTS;
SELECT COUNT(*) FROM BANKING_DB.SILVER.LEDGER;

SELECT COUNT(*) FROM BANKING_DB.BRONZE.TRANSACTIONS_STREAM;
SELECT COUNT(*) FROM BANKING_DB.BRONZE.SETTLEMENTS_STREAM;
SELECT COUNT(*) FROM BANKING_DB.BRONZE.LEDGER_STREAM;