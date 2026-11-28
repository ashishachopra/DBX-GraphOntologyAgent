# Databricks notebook source
# Build typed property graph and lightweight ontology from base tables.
from pyspark.sql import functions as F
CATALOG, SCHEMA = "graph_demo", "core"
P = f"{CATALOG}.{SCHEMA}"

def t(name): return spark.table(f"{P}.{name}")

def map_attr(**kwargs):
    return F.create_map(*[x for k,v in kwargs.items() for x in (F.lit(k), F.col(v).cast("string"))])

nodes = []
for tab, idcol, typ, labelcol in [
    ("customers","customer_id","Customer","email"),
    ("accounts","account_id","Account","account_type"),
    ("transactions","transaction_id","Transaction","transaction_type"),
    ("devices","device_id","Device","device_type")]:
    df=t(tab)
    nodes.append(df.select(F.col(idcol).alias("node_id"),F.lit(typ).alias("node_type"),F.col(labelcol).alias("label"),
        F.col("customer_id") if "customer_id" in df.columns else F.lit(None).cast("string").alias("customer_id"),
        F.col("account_id") if "account_id" in df.columns else F.lit(None).cast("string").alias("account_id"),
        F.col("transaction_id") if "transaction_id" in df.columns else F.lit(None).cast("string").alias("transaction_id"),
        F.col("device_id") if "device_id" in df.columns else F.lit(None).cast("string").alias("device_id"),
        F.map_from_arrays(F.array().cast("array<string>"),F.array().cast("array<string>")).alias("attributes")))
node_df=nodes[0]
for n in nodes[1:]: node_df=node_df.unionByName(n)
node_df.write.mode("overwrite").option("overwriteSchema","true").saveAsTable(f"{P}.graph_nodes")

c=t("customers"); a=t("accounts"); x=t("transactions"); d=t("devices")
edge_frames = [
    a.select(F.concat(F.lit("OWNS:"),"account_id").alias("edge_id"),F.col("customer_id").alias("src_node_id"),F.lit("Customer").alias("src_type"),F.lit("OWNS").alias("relationship"),F.col("account_id").alias("dst_node_id"),F.lit("Account").alias("dst_type"),F.col("opened_at").alias("event_ts"),F.lit(1.0).alias("weight"),F.map_from_arrays(F.array().cast("array<string>"),F.array().cast("array<string>")).alias("attributes")),
    d.select(F.concat(F.lit("USES:"),"device_id").alias("edge_id"),F.col("customer_id").alias("src_node_id"),F.lit("Customer").alias("src_type"),F.lit("USES_DEVICE").alias("relationship"),F.col("device_id").alias("dst_node_id"),F.lit("Device").alias("dst_type"),F.col("first_seen").alias("event_ts"),F.lit(1.0).alias("weight"),F.map_from_arrays(F.array().cast("array<string>"),F.array().cast("array<string>")).alias("attributes")),
    x.select(F.concat(F.lit("MADE:"),"transaction_id").alias("edge_id"),F.col("customer_id").alias("src_node_id"),F.lit("Customer").alias("src_type"),F.lit("MADE_TRANSACTION").alias("relationship"),F.col("transaction_id").alias("dst_node_id"),F.lit("Transaction").alias("dst_type"),F.col("transaction_ts").alias("event_ts"),F.col("amount").cast("double").alias("weight"),F.map_from_arrays(F.array().cast("array<string>"),F.array().cast("array<string>")).alias("attributes")),
    x.select(F.concat(F.lit("FROM:"),"transaction_id").alias("edge_id"),F.col("transaction_id").alias("src_node_id"),F.lit("Transaction").alias("src_type"),F.lit("FROM_ACCOUNT").alias("relationship"),F.col("account_id").alias("dst_node_id"),F.lit("Account").alias("dst_type"),F.col("transaction_ts").alias("event_ts"),F.col("amount").cast("double").alias("weight"),F.map_from_arrays(F.array().cast("array<string>"),F.array().cast("array<string>")).alias("attributes")),
    x.select(F.concat(F.lit("TO:"),"transaction_id").alias("edge_id"),F.col("transaction_id").alias("src_node_id"),F.lit("Transaction").alias("src_type"),F.lit("TO_ACCOUNT").alias("relationship"),F.col("counterparty_account_id").alias("dst_node_id"),F.lit("Account").alias("dst_type"),F.col("transaction_ts").alias("event_ts"),F.col("amount").cast("double").alias("weight"),F.map_from_arrays(F.array().cast("array<string>"),F.array().cast("array<string>")).alias("attributes"))]
e=edge_frames[0]
for f in edge_frames[1:]: e=e.unionByName(f)
e.write.mode("overwrite").option("overwriteSchema","true").saveAsTable(f"{P}.graph_edges")

# Ontology seed: classes, their core properties and relation semantics.
spark.sql(f"""
INSERT OVERWRITE TABLE {P}.ontology_classes VALUES
('Customer','Customer','A person or organization that holds accounts and uses devices',NULL,'customers','customer_id'),
('Account','Account','A financial account owned by a customer','Customer','accounts','account_id'),
('Transaction','Transaction','A money movement from a source account to a counterparty account','Account','transactions','transaction_id'),
('Device','Device','A device associated with a customer','Customer','devices','device_id')
""")
spark.sql(f"""
INSERT OVERWRITE TABLE {P}.ontology_relationships VALUES
('r1','OWNS','Customer','Account','Customer owns account','OWNS'),
('r2','USES_DEVICE','Customer','Device','Customer uses device','USES_DEVICE'),
('r3','MADE_TRANSACTION','Customer','Transaction','Customer initiated transaction','MADE_TRANSACTION'),
('r4','FROM_ACCOUNT','Transaction','Account','Transaction debits account','FROM_ACCOUNT'),
('r5','TO_ACCOUNT','Transaction','Account','Transaction credits counterparty account','TO_ACCOUNT')
""")
spark.sql(f"""
INSERT OVERWRITE TABLE {P}.ontology_mappings VALUES
('m1','Customer','customers','customer_id','Customer'),
('m2','Account','accounts','account_id','Account'),
('m3','Transaction','transactions','transaction_id','Transaction'),
('m4','Device','devices','device_id','Device')
""")
# Properties are generated from live source schemas so datatypes track the tables.
rows=[]
for cls,table in [('Customer','customers'),('Account','accounts'),('Transaction','transactions'),('Device','devices')]:
    for field in t(table).schema.fields:
        rows.append((f"{cls}.{field.name}",cls,field.name,field.dataType.simpleString(),f"{field.name} attribute of {cls}",field.name))
props=spark.createDataFrame(rows,["property_id","class_id","property_name","data_type","description","source_column"])
props.write.mode("overwrite").saveAsTable(f"{P}.ontology_properties")
print("Built graph_nodes, graph_edges, ontology tables")

