
# CELL 1: USE DEFAULT CATALOG & CREATE SCHEMAS
#
print(" Setting up schemas in default catalog...")

# Use the existing 'tt_hc_adb_ws' catalog (workspace catalog in Unity Catalog)
spark.sql("USE CATALOG tt_hc_adb_ws")

# Create schemas (Bronze, Silver, Gold)
spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

print("✅ Schemas created!")
print("\nStructure:")
print("  tt_hc_adb_ws.bronze")
print("  tt_hc_adb_ws.silver")
print("  tt_hc_adb_ws.gold")

# Verify
display(spark.sql("SHOW SCHEMAS IN tt_hc_adb_ws"))





# CELL 2: BRONZE LAYER - Create Sample Data
#
from pyspark.sql import Row
from datetime import date
from decimal import Decimal

print(" Creating Bronze Layer...")

# Create sample transaction data
data = [
    Row(TransactionID=1, PatientID=101, Amount=Decimal('250.00'), TransactionDate=date(2025, 1, 1)),
    Row(TransactionID=2, PatientID=102, Amount=Decimal('175.50'), TransactionDate=date(2025, 1, 2)),
    Row(TransactionID=3, PatientID=103, Amount=Decimal('300.00'), TransactionDate=date(2025, 1, 3)),
    Row(TransactionID=4, PatientID=101, Amount=Decimal('120.00'), TransactionDate=date(2025, 1, 4)),
    Row(TransactionID=5, PatientID=102, Amount=Decimal('300.00'), TransactionDate=date(2025, 1, 5)),
    Row(TransactionID=6, PatientID=103, Amount=Decimal('450.00'), TransactionDate=date(2025, 1, 6)),
    Row(TransactionID=7, PatientID=101, Amount=Decimal('200.00'), TransactionDate=date(2025, 1, 7)),
]

df_transactions = spark.createDataFrame(data)

# Write to Bronze as a managed Delta table
df_transactions.write.mode("overwrite").saveAsTable(
    "tt_hc_adb_ws.bronze.transactions"
)

print(f"✅ BRONZE LAYER COMPLETE!")
print(f"   Table: tt_hc_adb_ws.bronze.transactions")
print(f"   Records: {df_transactions.count()}")
print("\nSample data:")
display(df_transactions)


#
# CELL 3: SILVER LAYER - Clean & Validate
#
from pyspark.sql.functions import col, current_timestamp

print(" Creating Silver Layer...")

# Read from Bronze
df_bronze = spark.table("tt_hc_adb_ws.bronze.transactions")

# Data quality transformations
df_silver = df_bronze \
    .dropDuplicates(["TransactionID"]) \
    .filter(col("Amount") > 0) \
    .filter(col("TransactionID").isNotNull()) \
    .withColumn("load_timestamp", current_timestamp()) \
    .orderBy("TransactionDate")

# Write to Silver
df_silver.write.mode("overwrite").saveAsTable("tt_hc_adb_ws.silver.transactions")

print(f"✅ SILVER LAYER COMPLETE!")
print(f"   Table: tt_hc_adb_ws.silver.transactions")
print(f"   Records: {df_silver.count()}")
display(df_silver)



#
# CELL 4: GOLD LAYER - Business Analytics
#
from pyspark.sql.functions import sum, count, avg, round, max, min

print(" Creating Gold Layer...")

# Read from Silver
df_silver = spark.table("tt_hc_adb_ws.silver.transactions")

# Calculate business metrics
df_gold = df_silver.groupBy("TransactionDate") \
    .agg(
        sum("Amount").alias("TotalRevenue"),
        count("TransactionID").alias("TransactionCount"),
        round(avg("Amount"), 2).alias("AvgTransactionAmount"),
        max("Amount").alias("MaxTransaction"),
        min("Amount").alias("MinTransaction")
    ) \
    .orderBy("TransactionDate")

# Write to Gold
df_gold.write.mode("overwrite").saveAsTable("tt_hc_adb_ws.gold.daily_revenue")

print(f"✅ GOLD LAYER COMPLETE!")
print(f"   Table: tt_hc_adb_ws.gold.daily_revenue")
print(f"   Records: {df_gold.count()}")
display(df_gold)

# Business summary
total_revenue = df_silver.agg(sum("Amount")).collect()[0][0]
total_transactions = df_silver.count()

print(f"\n TOTAL REVENUE: ${total_revenue:,.2f}")
print(f" TOTAL TRANSACTIONS: {total_transactions}")



#
# CELL 5: VERIFICATION & BUSINESS QUERIES
#
print(" PIPELINE VERIFICATION\n")

# Show all tables
print(" BRONZE:")
display(spark.sql("SHOW TABLES IN tt_hc_adb_ws.bronze"))

print("\n SILVER:")
display(spark.sql("SHOW TABLES IN tt_hc_adb_ws.silver"))

print("\n GOLD:")
display(spark.sql("SHOW TABLES IN tt_hc_adb_ws.gold"))

# Sample queries
print("\n Top Revenue Days:")
display(spark.sql("""
    SELECT 
        TransactionDate,
        TotalRevenue,
        TransactionCount
    FROM tt_hc_adb_ws.gold.daily_revenue
    ORDER BY TotalRevenue DESC
    LIMIT 3
"""))

print("\n Patient Spending Analysis:")
display(spark.sql("""
    SELECT 
        PatientID,
        COUNT(*) as NumTransactions,
        SUM(Amount) as TotalSpent,
        ROUND(AVG(Amount), 2) as AvgAmount
    FROM tt_hc_adb_ws.silver.transactions
    GROUP BY PatientID
    ORDER BY TotalSpent DESC
"""))

print("\n COMPLETE PIPELINE SUCCESS!")
print("   ✅ Bronze → Silver → Gold")
print("   ✅ Unity Catalog implementation")
print("   ✅ Delta Lake managed tables")
