from pyspark.sql import functions as F
CATALOG, SCHEMA, N = "graph_demo", "core", 200_000
P=f"{CATALOG}.{SCHEMA}"
def save(df,name): df.write.format("delta").mode("overwrite").option("overwriteSchema","true").saveAsTable(f"{P}.{name}")
b=spark.range(N).withColumnRenamed("id","n"); i=F.col("n")
def pick(vals, col): return F.element_at(F.array(*[F.lit(x) for x in vals]), (col%len(vals)+1).cast("int"))
customers=b.select(F.format_string("C%06d",i).alias("customer_id"),pick(["Alex","Jordan","Taylor","Morgan","Casey","Riley","Sam","Avery"],i).alias("first_name"),pick(["Nguyen","Patel","Smith","Garcia","Brown","Wilson","Kim","Singh"],i).alias("last_name"),F.concat(F.lit("customer"),F.format_string("%06d",i),F.lit("@example.test")).alias("email"),F.format_string("+1-555-%07d",i).alias("phone"),pick(["retail","small_business","premium","enterprise"],i).alias("segment"),pick(["US","AU","GB","CA","SG"],i).alias("country"),F.expr("timestampadd(DAY, CAST(n % 2000 AS INT), TIMESTAMP'2020-01-01 00:00:00')").alias("created_at"),pick(["low","medium","high"],i).alias("risk_tier"))
save(customers,"customers")
accounts=b.select(F.format_string("A%06d",i).alias("account_id"),F.format_string("C%06d",i).alias("customer_id"),pick(["checking","savings","credit"],i).alias("account_type"),pick(["USD","AUD","GBP","CAD","SGD"],i).alias("currency"),F.expr("timestampadd(DAY, CAST(n % 1800 AS INT), TIMESTAMP'2020-02-01 00:00:00')").alias("opened_at"),F.when(i%20==0,"dormant").otherwise("active").alias("status"),F.round(F.pmod(i*37,F.lit(100000))/100.0,2).cast("decimal(18,2)").alias("balance"))
save(accounts,"accounts")
# Explicit planted patterns (indices 0-7 cycle, 20-79 dense cluster, 100-123 Ponzi flow).
# All other transactions use a deterministic valid-account mapping.
s=b.withColumn("src",i).withColumn("dst",F.pmod(i*7919+17,F.lit(N)))
# Directed 8-account cycle.
s=s.withColumn("src",F.when(i<8,i).otherwise(F.col("src"))).withColumn("dst",F.when(i<8,F.pmod(i+1,F.lit(8))).otherwise(F.col("dst")))
# Strongly connected dense cluster of ten accounts, several overlapping cycles.
cluster_src=100+i%10; cluster_dst=100+F.pmod(i%10+1+(i/10).cast("int")%8,F.lit(10))
s=s.withColumn("src",F.when((i>=20)&(i<80),cluster_src).otherwise(F.col("src"))).withColumn("dst",F.when((i>=20)&(i<80),cluster_dst).otherwise(F.col("dst")))
# 20 independent inflows into A000500 followed by 4 larger outflows.
s=s.withColumn("src",F.when((i>=100)&(i<120),600+i-100).when((i>=120)&(i<124),F.lit(500)).otherwise(F.col("src")))
s=s.withColumn("dst",F.when((i>=100)&(i<120),F.lit(500)).when((i>=120)&(i<124),700+i-120).otherwise(F.col("dst")))
tag=F.when(i<8,"CYCLE_FIXTURE").when((i>=20)&(i<80),"CLUSTER_FIXTURE").when((i>=100)&(i<120),"PONZI_IN_FIXTURE").when((i>=120)&(i<124),"PONZI_OUT_FIXTURE").otherwise("NORMAL")
amount=F.when((i>=100)&(i<120),F.lit(1000.0)).when((i>=120)&(i<124),F.lit(6000.0)).when((i>=20)&(i<80),F.lit(200.0)).otherwise(F.round(F.pmod(i*113,F.lit(500000))/100.0+1,2))
transactions=s.select(F.format_string("T%06d",i).alias("transaction_id"),F.format_string("A%06d",F.col("src")).alias("account_id"),F.format_string("A%06d",F.col("dst")).alias("counterparty_account_id"),F.format_string("C%06d",F.col("src")).alias("customer_id"),F.when((i>=100)&(i<124),F.expr("timestampadd(MINUTE, CAST(n - 100 AS INT), TIMESTAMP'2024-01-01 00:00:00')")).otherwise(F.expr("timestampadd(MINUTE, CAST(n % 500000 AS INT), TIMESTAMP'2024-01-01 00:00:00')")).alias("transaction_ts"),F.when(tag!="NORMAL","transfer").otherwise(pick(["purchase","transfer","payment","refund"],i)).alias("transaction_type"),amount.cast("decimal(18,2)").alias("amount"),pick(["USD","AUD","GBP","CAD","SGD"],i).alias("currency"),pick(["mobile","web","pos","branch"],i).alias("channel"),F.format_string("M%05d",F.pmod(i*31,F.lit(10000))).alias("merchant_id"),pick(["US","AU","GB","CA","SG"],i).alias("country"),F.round(F.pmod(i*17,F.lit(1000))/1000.0,3).alias("risk_score"),tag.alias("scenario_tag"))
save(transactions,"transactions")
devices=b.select(F.format_string("D%06d",i).alias("device_id"),F.format_string("C%06d",i).alias("customer_id"),pick(["phone","tablet","laptop"],i).alias("device_type"),pick(["iOS","Android","Windows","macOS","Linux"],i).alias("os"),F.expr("timestampadd(DAY, CAST(n % 1500 AS INT), TIMESTAMP'2022-01-01 00:00:00')").alias("first_seen"),F.expr("timestampadd(DAY, CAST(n % 300 AS INT), TIMESTAMP'2025-01-01 00:00:00')").alias("last_seen"),pick(["US","AU","GB","CA","SG"],i).alias("ip_country"),(i%7!=0).alias("trusted"),F.sha2(F.concat(F.lit("device-fingerprint-"),i.cast("string")),256).alias("device_fingerprint"))
save(devices,"devices")
for t in ["customers","accounts","transactions","devices"]: print(t,spark.table(f"{P}.{t}").count())

