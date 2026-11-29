
from snowflake.snowpark.context import get_active_session
from snowflake.snowpark.functions import col, when, lit,sum,count
session=get_active_session()
session.use_role("SYSADMIN")
session.use_warehouse("BANKING_WH")
df = session.table("BANKING_DB.SILVER.TRANSACTIONS")
result=df.select(
"TRANSACTION_ID",
"CUSTOMER_ID",
"AMOUNT",
"CURRENCY"
).filter(
col("AMOUNT")>=200
).with_column(
"TRANSACTION CATEGORY",
when(col("AMOUNT") >= 300, lit ("HIGH")).otherwise(lit("MEDIUM"))
)
#result.show()

#-----------------------------------------------------------------------------
#GROUP BY

from snowflake.snowpark.context import get_active_session
from snowflake.snowpark.functions import col, when, lit,sum,count
session=get_active_session()
session.use_role("SYSADMIN")
session.use_warehouse("BANKING_WH")
settlements = session.table("BANKING_DB.SILVER.SETTLEMENTS")
result = settlements.group_by("TRANSACTION_ID","CURRENCY").agg(
sum(col("AMOUNT")).alias("TOTAL_SETTLED_AMOUNT"),
count(col("SETTLEMENT_ID")).alias("SETTLEMENT COUNT")
)
#result.show()
#--------------------------------------------------------------------------------------

#JOINS
transactions =session.table("BANKING_DB.SILVER.TRANSACTIONS")
settlements = session.table("BANKING_DB.SILVER.SETTLEMENTS")
settlement_summary = settlements.group_by(
"TRANSACTION_ID", "CURRENCY"
).agg(
sum(col("AMOUNT")).alias("TOTAL_SETTLED_AMOUNT"),
count(col("SETTLEMENT_ID")).alias("SETTLEMENT_COUNT")
)
joined_data= transactions.join(
settlement_summary, transactions["TRANSACTION_ID"] ==            settlement_summary['TRANSACTION_ID'],"left"). select(
transactions["TRANSACTION_ID"].alias("TRANSACTION_ID"),
transactions["AMOUNT"].alias("TRANSACTION_AMOUNT"),
transactions["CURRENCY"].alias("TRANSACTION_CURRENCY"),
settlement_summary["TOTAL_SETTLED_AMOUNT"],
settlement_summary["CURRENCY"].alias("SETTLEMENT_CURRENCY"),
settlement_summary["SETTLEMENT_COUNT"])
#joined_data.show()

#------------------------------------------------------------------------------

from snowflake.snowpark.context import get_active_session
from snowflake.snowpark.functions import col, sum, count, when, lit
session = get_active_session()
session.use_role("SYSADMIN")
session.use_warehouse("BANKING_WH")
# Read transactions
transactions = session.table(
    "BANKING_DB.SILVER.TRANSACTIONS"
).select(
    "TRANSACTION_ID",
    col("AMOUNT").alias("TRANSACTION_AMOUNT"),
    col("CURRENCY").alias("TRANSACTION_CURRENCY")
)
# Read settlements
settlements = session.table(
    "BANKING_DB.SILVER.SETTLEMENTS"
)
# Aggregate settlements
settlement_summary = settlements.group_by(
    "TRANSACTION_ID", "CURRENCY"
).agg(
    sum(col("AMOUNT")).alias("TOTAL_SETTLED_AMOUNT"),
    count(col("SETTLEMENT_ID")).alias("SETTLEMENT_COUNT")
).with_column_renamed(
    "CURRENCY", "SETTLEMENT_CURRENCY"
)
# Join transactions and settlements
joined_data = transactions.join(
    settlement_summary,
    "TRANSACTION_ID",
    "left"
)
# Read ledger
ledger = session.table(
    "BANKING_DB.SILVER.LEDGER"
).select(
    "TRANSACTION_ID",
    col("POSTED_AMOUNT").alias("LEDGER_AMOUNT"),
    col("CURRENCY").alias("LEDGER_CURRENCY")
)
# Join ledger
reconciliation = joined_data.join(
    ledger,
    "TRANSACTION_ID",
    "left"
)
# Apply reconciliation rules
final_data = reconciliation.with_column(
    "SETTLEMENT_STATUS",
    when(col("TOTAL_SETTLED_AMOUNT").is_null(),
         lit("MISSING SETTLEMENT"))
    .when(col("TRANSACTION_CURRENCY") != col("SETTLEMENT_CURRENCY"),
          lit("CURRENCY MISMATCH"))
    .when(col("TRANSACTION_AMOUNT") != col("TOTAL_SETTLED_AMOUNT"),
          lit("AMOUNT MISMATCH"))
    .otherwise(lit("MATCHED"))
).with_column(
    "LEDGER_STATUS",
    when(col("LEDGER_AMOUNT").is_null(),
         lit("MISSING LEDGER"))
    .when(col("TRANSACTION_CURRENCY") != col("LEDGER_CURRENCY"),
          lit("CURRENCY MISMATCH"))
    .when(col("TRANSACTION_AMOUNT") != col("LEDGER_AMOUNT"),
          lit("AMOUNT MISMATCH"))
    .otherwise(lit("MATCHED"))
)
#Display final results
#final_data.show()
#Save results into Gold table
final_data.write.mode("overwrite").save_as_table(
   "BANKING_DB.GOLD.TRANSACTION_RECONCILIATION"
)
print("Gold table successfully created")

#---------------------------------------------------------------------------------



