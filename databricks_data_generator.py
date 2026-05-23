from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit
from pyspark.sql.types import *
import random
from datetime import datetime, timedelta

spark = SparkSession.builder.getOrCreate()

# ==========================================
# Catalog / Schema / Volume Setup
# ==========================================

spark.sql("USE CATALOG upi_catalog")
spark.sql("USE SCHEMA default")

spark.sql("""
CREATE VOLUME IF NOT EXISTS upi_catalog.default.upi_rawdata
""")

base_path = "/Volumes/upi_catalog/default/upi_rawdata/"

# ==========================================
# Customer Master Data
# ==========================================

customer_data = []
cities = ["Chennai", "Bangalore", "Mumbai", "Delhi", "Hyderabad"]
banks = ["SBI", "HDFC", "ICICI", "Axis", "Kotak"]

for i in range(1, 101):
    customer_data.append((
        f"CUST{i:03}",
        f"Customer_{i}",
        random.randint(18, 60),
        random.choice(cities),
        random.choice(banks)
    ))

customer_schema = StructType([
    StructField("customer_id", StringType(), True),
    StructField("customer_name", StringType(), True),
    StructField("age", IntegerType(), True),
    StructField("city", StringType(), True),
    StructField("bank_name", StringType(), True)
])

customer_df = spark.createDataFrame(customer_data, customer_schema)

# ==========================================
# Merchant Master Data
# ==========================================

merchant_data = []
merchant_types = ["Food", "Travel", "Shopping", "Fuel", "Medical"]

for i in range(1, 31):
    merchant_data.append((
        f"MER{i:03}",
        f"Merchant_{i}",
        random.choice(merchant_types)
    ))

merchant_schema = StructType([
    StructField("merchant_id", StringType(), True),
    StructField("merchant_name", StringType(), True),
    StructField("merchant_type", StringType(), True)
])

merchant_df = spark.createDataFrame(merchant_data, merchant_schema)

# ==========================================
# UPI Transaction Data
# ==========================================

txn_data = []
status_list = ["SUCCESS", "FAILED", "PENDING"]

for i in range(1, 1001):
    txn_time = datetime.now() - timedelta(
        minutes=random.randint(1, 10000)
    )

    txn_data.append((
        f"TXN{i:06}",
        random.choice(customer_data)[0],
        random.choice(merchant_data)[0],
        float(round(random.uniform(10, 5000), 2)),
        random.choice(status_list),
        txn_time
    ))

txn_schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("merchant_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("status", StringType(), True),
    StructField("transaction_time", TimestampType(), True)
])

txn_df = spark.createDataFrame(txn_data, txn_schema)

# ==========================================
# Fraud Logs
# ==========================================

fraud_df = txn_df.filter(
    col("amount") > 4000
).withColumn(
    "fraud_flag",
    lit("YES")
)

# ==========================================
# Device Logs
# ==========================================

device_data = []
devices = ["Android", "iPhone", "Tablet"]

for i in range(1, 101):
    device_data.append((
        f"CUST{i:03}",
        random.choice(devices),
        f"192.168.1.{random.randint(1,255)}"
    ))

device_schema = StructType([
    StructField("customer_id", StringType(), True),
    StructField("device_type", StringType(), True),
    StructField("ip_address", StringType(), True)
])

device_df = spark.createDataFrame(device_data, device_schema)

# ==========================================
# Write Data to Volume
# ==========================================

customer_df.write.mode("overwrite").option("header", True).csv(
    base_path + "customer_master"
)

merchant_df.write.mode("overwrite").option("header", True).csv(
    base_path + "merchant_master"
)

txn_df.write.mode("overwrite").option("header", True).csv(
    base_path + "upi_transactions_20260508"
)

device_df.write.mode("overwrite").option("header", True).csv(
    base_path + "device_logs"
)

fraud_df.write.mode("overwrite").json(
    base_path + "fraud_logs"
)

# ==========================================
# Output Check
# ==========================================

print("UPI Banking Dataset Generated Successfully")
print("Customer Count:", customer_df.count())
print("Merchant Count:", merchant_df.count())
print("Transaction Count:", txn_df.count())
print("Fraud Count:", fraud_df.count())
print("Device Count:", device_df.count())

display(txn_df)