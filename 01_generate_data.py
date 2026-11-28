# Databricks notebook source
# Synthetic generator: exactly 200,000 rows per base table, all IDs cross-reference.
# Run after 00_ddl.sql. Set CATALOG/SCHEMA to match your workspace.
from pyspark.sql import functions as F
from pyspark.sql import types as T

CATALOG = "graph_demo"
SCHEMA = "core"
N = 200_000
P = f"{CATALOG}.{SCHEMA}"

# Small deterministic lists; Spark generates rows in parallel without driver-side data.
def save(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{P}.{name}")

base = spark.range(0, N).withColumnRenamed("id", "n")
idx = F.col("n")
ids = base

customers = ids.select(
    F.format_string("C%06d", idx).alias("customer_id"),
    F.element_at(F.array(*[F.lit(x) for x in ["Alex","Jordan","Taylor","Morgan","Casey","Riley","Sam","Avery"]]), (idx % 8 + 1).cast("int")).alias("first_name"),
    F.element_at(F.array(*[F.lit(x) for x in ["Nguyen","Patel","Smith","Garcia","Brown","Wilson","Kim","Singh"]]), (idx % 8 + 1).cast("int")).alias("last_name"),
    F.concat(F.lit("customer"), F.format_string("%06d", idx), F.lit("@example.test")).alias("email"),
    F.format_string("+1-555-%07d", idx).alias("phone"),
    F.element_at(F.array(*[F.lit(x) for x in ["retail","small_business","premium","enterprise"]]), (idx % 4 + 1).cast("int")).alias("segment"),
    F.element_at(F.array(*[F.lit(x) for x in ["US","AU","GB","CA","SG"]]), (idx % 5 + 1).cast("int")).alias("country"),
    F.expr("timestamp'2020-01-01 00:00:00' + INTERVAL 1 DAY * CAST(n % 2000 AS INT)").alias("created_at"),
    F.element_at(F.array(*[F.lit(x) for x in ["low","medium","high"]]), (idx % 3 + 1).cast("int")).alias("risk_tier")
)
save(customers, "customers")

accounts = ids.select(
    F.format_string("A%06d", idx).alias("account_id"),
    F.format_string("C%06d", idx).alias("customer_id"),
    F.element_at(F.array(*[F.lit(x) for x in ["checking","savings","credit"]]), (idx % 3 + 1).cast("int")).alias("account_type"),
    F.element_at(F.array(*[F.lit(x) for x in ["USD","AUD","GBP","CAD","SGD"]]), (idx % 5 + 1).cast("int")).alias("currency"),
    F.expr("timestamp'2020-02-01 00:00:00' + INTERVAL 1 DAY * CAST(n % 1800 AS INT)").alias("opened_at"),
    F.when(idx % 20 == 0, "dormant").otherwise("active").alias("status"),
    F.round(((idx * 37) % 100000) / 100.0, 2).cast("decimal(18,2)").alias("balance")
)
save(accounts, "accounts")

# Every transaction references an existing source account/customer and existing destination account.
# Directed cycles/short paths are deliberately present for traversal exercises.
tx = ids.withColumn("dst", F.pmod(idx * 7919 + 17, F.lit(N)))
transactions = tx.select(
    F.format_string("T%06d", idx).alias("transaction_id"),
    F.format_string("A%06d", idx).alias("account_id"),
    F.format_string("A%06d", F.col("dst")).alias("counterparty_account_id"),
    F.format_string("C%06d", idx).alias("customer_id"),
    F.expr("timestamp'2024-01-01 00:00:00' + INTERVAL 1 MINUTE * CAST(n % 500000 AS INT)").alias("transaction_ts"),
    F.element_at(F.array(*[F.lit(x) for x in ["purchase","transfer","payment","refund"]]), (idx % 4 + 1).cast("int")).alias("transaction_type"),
    F.round(((idx * 113) % 500000) / 100.0 + 1, 2).cast("decimal(18,2)").alias("amount"),
    F.element_at(F.array(*[F.lit(x) for x in ["USD","AUD","GBP","CAD","SGD"]]), (idx % 5 + 1).cast("int")).alias("currency"),
    F.element_at(F.array(*[F.lit(x) for x in ["mobile","web","pos","branch"]]), (idx % 4 + 1).cast("int")).alias("channel"),
    F.format_string("M%05d", F.pmod(idx * 31, F.lit(10000))).alias("merchant_id"),
    F.element_at(F.array(*[F.lit(x) for x in ["US","AU","GB","CA","SG"]]), (idx % 5 + 1).cast("int")).alias("country"),
    F.round(F.pmod(idx * 17, F.lit(1000)) / 1000.0, 3).alias("risk_score")
)
save(transactions, "transactions")

devices = ids.select(
    F.format_string("D%06d", idx).alias("device_id"),
    F.format_string("C%06d", idx).alias("customer_id"),
    F.element_at(F.array(*[F.lit(x) for x in ["phone","tablet","laptop"]]), (idx % 3 + 1).cast("int")).alias("device_type"),
    F.element_at(F.array(*[F.lit(x) for x in ["iOS","Android","Windows","macOS","Linux"]]), (idx % 5 + 1).cast("int")).alias("os"),
    F.expr("timestamp'2022-01-01 00:00:00' + INTERVAL 1 DAY * CAST(n % 1500 AS INT)").alias("first_seen"),
    F.expr("timestamp'2025-01-01 00:00:00' + INTERVAL 1 DAY * CAST(n % 300 AS INT)").alias("last_seen"),
    F.element_at(F.array(*[F.lit(x) for x in ["US","AU","GB","CA","SG"]]), (idx % 5 + 1).cast("int")).alias("ip_country"),
    (idx % 7 != 0).alias("trusted"),
    F.sha2(F.concat(F.lit("device-fingerprint-"), idx.cast("string")), 256).alias("device_fingerprint")
)
save(devices, "devices")

# Helpful statistics; expect 200000 for each row.
for table in ["customers", "accounts", "transactions", "devices"]:
    print(table, spark.table(f"{P}.{table}").count())

