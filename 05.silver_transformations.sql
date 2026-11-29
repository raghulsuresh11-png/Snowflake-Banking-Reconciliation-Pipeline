USE ROLE SYSADMIN;
USE WAREHOUSE BANKING_WH;
USE DATABASE BANKING_DB;
USE SCHEMA BRONZE;

SELECT * FROM RAW_SETTLEMENTS;
SELECT COUNT(*) FROM RAW_SETTLEMENTS;

DESC TABLE RAW_SETTLEMENTS;

SELECT 
    RAW_DATA:settlement_id AS settlement_id,
    RAW_DATA:transaction_id AS transaction_id,
    RAW_DATA:payment.amount AS amount,
    RAW_DATA:payment.currency AS currency,
    RAW_DATA:settled_at AS settled_at
FROM RAW_SETTLEMENTS;

SELECT
    RAW_DATA:settlement_id::VARCHAR AS settlement_id,
    RAW_DATA:transaction_id::VARCHAR AS transaction_id,
    RAW_DATA:payment.amount::NUMBER(18,2) AS amount,
    RAW_DATA:payment.currency::VARCHAR AS currency,
    RAW_DATA:settled_at::VARCHAR::TIMESTAMP_TZ AS settled_at,
    SOURCE_FILE,
    INGESTION_TS
FROM RAW_SETTLEMENTS;

--ERROR HANDLING - INVALID VALUES
SELECT
RAW_DATA:settlement_id::VARCHAR AS settlement_id,
RAW_DATA:transaction_id::VARCHAR AS transaction_id,
TRY_TO_DECIMAL(
RAW_DATA:payment.amount::VARCHAR,18,2
) AS amount,
RAW_DATA:payment.currency::VARCHAR AS currency,
TRY_TO_TIMESTAMP_TZ(
RAW_DATA:settled_at::VARCHAR
) AS settled_at,
SOURCE_FILE,
INGESTION_TS

FROM RAW_SETTLEMENTS;


--DATA VALIDATION



WITH transformed_data AS
(
SELECT 
    RAW_DATA:settlement_id::VARCHAR AS settlement_id,
    RAW_DATA:transaction_id::VARCHAR AS transaction_id,
    TRY_TO_DECIMAL(
        RAW_DATA:payment.amount::VARCHAR,18,2
    ) AS amount,
    RAW_DATA:payment.currency::VARCHAR AS currency,
    TRY_TO_TIMESTAMP_TZ(
        RAW_DATA:settled_at::VARCHAR
    ) AS settled_at,
    SOURCE_FILE,
    INGESTION_TS
FROM RAW_SETTLEMENTS
)

SELECT *,
    CASE 
        WHEN settlement_id IS NULL
        OR TRIM(settlement_id)=''
        THEN 'INVALID SETTLEMENT ID'

        WHEN transaction_id IS NULL
        OR TRIM(transaction_id)=''
        THEN 'INVALID TRANSACTION ID'

        WHEN amount IS NULL OR amount<=0
        THEN 'INVALID AMOUNT'

        WHEN currency IS NULL
        OR currency NOT IN ('EUR','USD')
        THEN 'INVALID CURRENCY'

        WHEN settled_at IS NULL
        THEN 'INVALID TIMESTAMP'

        ELSE 'VALID'
    END AS validation_status
FROM transformed_data;

--JSON TRANSFORMATION
WITH test_data AS (
    SELECT PARSE_JSON('{
        "settlement_id": "S001",
        "transaction_id": "TX001",
        "payment": {
            "amount": "100.50",
            "currency": "eur"
        }
    }') AS RAW_DATA
),

transformed_data AS (
    SELECT
        RAW_DATA,
        OBJECT_INSERT(
            OBJECT_INSERT(
                RAW_DATA:payment::OBJECT,
                'currency',
                UPPER(RAW_DATA:payment.currency::VARCHAR),
                TRUE
            ),
            'amount',
            TRY_TO_DECIMAL(
                RAW_DATA:payment.amount::VARCHAR, 18, 2
            ),
            TRUE
        ) AS transformed_payment
    FROM test_data
)

SELECT
    OBJECT_INSERT(
        RAW_DATA::OBJECT,
        'payment',
        transformed_payment,
        TRUE
    )::VARIANT AS transformed_json
FROM transformed_data;

--DEDUPLICATION
SELECT  
    RAW_DATA:settlement_id::VARCHAR AS settlement_id,
    COUNT(*) AS record_count
    FROM RAW_SETTLEMENTS
    GROUP BY settlement_id
    HAVING COUNT(*)>1;

--REMOVING DUPLICATES
WITH transformed_data AS (
    SELECT
        RAW_DATA:settlement_id::VARCHAR AS settlement_id,
        RAW_DATA:transaction_id::VARCHAR AS transaction_id,
        TRY_TO_DECIMAL(
            RAW_DATA:payment.amount::VARCHAR, 18, 2
        ) AS amount,
        RAW_DATA:payment.currency::VARCHAR AS currency,
        TRY_TO_TIMESTAMP_TZ(
            RAW_DATA:settled_at::VARCHAR
        ) AS settled_at,
        SOURCE_FILE,
        INGESTION_TS
    FROM RAW_SETTLEMENTS
)
SELECT * FROM transformed_data
QUALIFY ROW_NUMBER() OVER (PARTITION BY settlement_id ORDER BY ingestion_ts DESC)=1;

--SILVER MASTER TABLE 

-- SETTLEMENTS

CREATE TABLE IF NOT EXISTS BANKING_DB.SILVER.SETTLEMENTS AS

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

        SOURCE_FILE,
        INGESTION_TS

    FROM BANKING_DB.BRONZE.RAW_SETTLEMENTS
    WHERE NOT COALESCE(IS_NULL_VALUE(RAW_DATA:settlement_id), FALSE)
      AND NOT COALESCE(IS_NULL_VALUE(RAW_DATA:transaction_id), FALSE)
)

SELECT *
FROM transformed_data
WHERE settlement_id IS NOT NULL
    AND transaction_id IS NOT NULL
    AND amount IS NOT NULL
    AND amount > 0
    AND currency IN ('EUR', 'USD')
    AND settled_at IS NOT NULL

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY settlement_id
    ORDER BY ingestion_ts DESC
) = 1;


SELECT * FROM BANKING_DB.SILVER.SETTLEMENTS;

SELECT COUNT(*) FROM BANKING_DB.SILVER.SETTLEMENTS;

SELECT COUNT(*) FROM BANKING_DB.BRONZE.RAW_SETTLEMENTS;

-- TRANSACTIONS

CREATE TABLE IF NOT EXISTS BANKING_DB.SILVER.TRANSACTIONS AS

SELECT
    TRIM(transaction_id) AS transaction_id,
    TRIM(customer_id) AS customer_id,
    amount,
    UPPER(TRIM(currency)) AS currency,
    transaction_ts,
    source_file,
    ingestion_ts

FROM BANKING_DB.BRONZE.RAW_TRANSACTIONS

WHERE NULLIF(TRIM(transaction_id), '') IS NOT NULL
    AND NULLIF(TRIM(customer_id), '') IS NOT NULL
    AND amount > 0
    AND UPPER(TRIM(currency)) IN ('EUR', 'USD')
    AND transaction_ts IS NOT NULL

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY TRIM(transaction_id)
    ORDER BY ingestion_ts DESC
) = 1;

SELECT * FROM BANKING_DB.SILVER.TRANSACTIONS;

SELECT COUNT(*) FROM BANKING_DB.SILVER.TRANSACTIONS;

SELECT COUNT(*) FROM BANKING_DB.BRONZE.RAW_TRANSACTIONS;

--LEDGER
CREATE TABLE IF NOT EXISTS BANKING_DB.SILVER.LEDGER AS

SELECT
    TRIM(ledger_id) AS ledger_id,
    TRIM(transaction_id) AS transaction_id,
    posted_amount,
    UPPER(TRIM(currency)) AS currency,
    posted_ts,
    source_file,
    ingestion_ts

FROM BANKING_DB.BRONZE.RAW_LEDGER

WHERE NULLIF(TRIM(ledger_id), '') IS NOT NULL
    AND NULLIF(TRIM(transaction_id), '') IS NOT NULL
    AND posted_amount > 0
    AND UPPER(TRIM(currency)) IN ('EUR', 'USD')
    AND posted_ts IS NOT NULL

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY TRIM(ledger_id)
    ORDER BY ingestion_ts DESC
) = 1;

-- CUSTOMERS


CREATE TABLE IF NOT EXISTS BANKING_DB.SILVER.CUSTOMERS AS

SELECT
    TRIM(customer_id) AS customer_id,
    UPPER(TRIM(customer_segment)) AS customer_segment,
    UPPER(TRIM(country_code)) AS country_code,
    source_file,
    ingestion_ts

FROM BANKING_DB.BRONZE.RAW_CUSTOMERS

WHERE NULLIF(TRIM(customer_id), '') IS NOT NULL
    AND NULLIF(TRIM(customer_segment), '') IS NOT NULL
    AND LENGTH(TRIM(country_code)) = 2

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY TRIM(customer_id)
    ORDER BY ingestion_ts DESC
) = 1;

--COUNTRIES

CREATE TABLE IF NOT EXISTS BANKING_DB.SILVER.COUNTRIES AS

SELECT
    UPPER(TRIM(country_code)) AS country_code,
    TRIM(country_name) AS country_name,
    TRIM(region) AS region,
    source_file,
    ingestion_ts

FROM BANKING_DB.BRONZE.RAW_COUNTRIES

WHERE LENGTH(TRIM(country_code)) = 2
    AND NULLIF(TRIM(country_name), '') IS NOT NULL
    AND NULLIF(TRIM(region), '') IS NOT NULL

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY UPPER(TRIM(country_code))
    ORDER BY ingestion_ts DESC
) = 1;


--VALIDATION
SELECT 'TRANSACTIONS' AS table_name, COUNT(*) AS record_count
FROM BANKING_DB.SILVER.TRANSACTIONS

UNION ALL

SELECT 'SETTLEMENTS', COUNT(*)
FROM BANKING_DB.SILVER.SETTLEMENTS

UNION ALL

SELECT 'LEDGER', COUNT(*)
FROM BANKING_DB.SILVER.LEDGER

UNION ALL

SELECT 'CUSTOMERS', COUNT(*)
FROM BANKING_DB.SILVER.CUSTOMERS

UNION ALL

SELECT 'COUNTRIES', COUNT(*)
FROM BANKING_DB.SILVER.COUNTRIES;



SELECT *
FROM BANKING_DB.GOLD.TRANSACTION_RECONCILIATION;
