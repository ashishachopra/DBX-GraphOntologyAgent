from pyspark.sql import functions as F
CATALOG,SCHEMA="graph_demo","core"; P=f"{CATALOG}.{SCHEMA}"
def t(n): return spark.table(f"{P}.{n}")
empty=F.map_from_arrays(F.array().cast("array<string>"),F.array().cast("array<string>"))
nodes=[]
for tab,key,typ,label in [("customers","customer_id","Customer","email"),("accounts","account_id","Account","account_type"),("transactions","transaction_id","Transaction","transaction_type"),("devices","device_id","Device","device_type")]:
 d=t(tab)
 nodes.append(d.select(F.col(key).alias("node_id"),F.lit(typ).alias("node_type"),F.col(label).alias("label"),*( [F.col(c) if c in d.columns else F.lit(None).cast("string").alias(c) for c in ["customer_id","account_id","transaction_id","device_id"]]),empty.alias("attributes")))
n=nodes[0]
for f in nodes[1:]: n=n.unionByName(f)
n.write.mode("overwrite").option("overwriteSchema","true").saveAsTable(f"{P}.graph_nodes")
a,x,d=t("accounts"),t("transactions"),t("devices")
def edge(df,id_expr,src,src_type,rel,dst,dst_type,ts,weight,attrs=empty):
 return df.select(id_expr.alias("edge_id"),F.col(src).alias("src_node_id"),F.lit(src_type).alias("src_type"),F.lit(rel).alias("relationship"),F.col(dst).alias("dst_node_id"),F.lit(dst_type).alias("dst_type"),F.col(ts).alias("event_ts"),F.col(weight).cast("double").alias("weight"),attrs.alias("attributes"))
edges=[edge(a,F.concat(F.lit("OWNS:"),F.col("account_id")),"customer_id","Customer","OWNS","account_id","Account","opened_at",F.lit(1)),edge(d,F.concat(F.lit("USES:"),F.col("device_id")),"customer_id","Customer","USES_DEVICE","device_id","Device","first_seen",F.lit(1)),edge(x,F.concat(F.lit("MADE:"),F.col("transaction_id")),"customer_id","Customer","MADE_TRANSACTION","transaction_id","Transaction","transaction_ts",F.col("amount")),edge(x,F.concat(F.lit("FROM:"),F.col("transaction_id")),"transaction_id","Transaction","FROM_ACCOUNT","account_id","Account","transaction_ts",F.col("amount")),edge(x,F.concat(F.lit("TO:"),F.col("transaction_id")),"transaction_id","Transaction","TO_ACCOUNT","counterparty_account_id","Account","transaction_ts",F.col("amount")),edge(x,F.concat(F.lit("TRANSFER:"),F.col("transaction_id")),"account_id","Account","TRANSFER_TO","counterparty_account_id","Account","transaction_ts",F.col("amount"),F.create_map(F.lit("scenario_tag"),F.col("scenario_tag")))]
e=edges[0]
for f in edges[1:]: e=e.unionByName(f)
e.write.mode("overwrite").option("overwriteSchema","true").saveAsTable(f"{P}.graph_edges")
spark.sql(f"INSERT OVERWRITE TABLE {P}.ontology_classes VALUES ('Customer','Customer','Person or organization',NULL,'customers','customer_id'),('Account','Account','Financial account','Customer','accounts','account_id'),('Transaction','Transaction','Money movement','Account','transactions','transaction_id'),('Device','Device','Customer device','Customer','devices','device_id')")
spark.sql(f"INSERT OVERWRITE TABLE {P}.ontology_relationships VALUES ('r1','OWNS','Customer','Account','Customer owns account','OWNS'),('r2','USES_DEVICE','Customer','Device','Customer uses device','USES_DEVICE'),('r3','MADE_TRANSACTION','Customer','Transaction','Customer initiated transaction','MADE_TRANSACTION'),('r4','FROM_ACCOUNT','Transaction','Account','Transaction debits source account','FROM_ACCOUNT'),('r5','TO_ACCOUNT','Transaction','Account','Transaction credits destination account','TO_ACCOUNT'),('r6','TRANSFER_TO','Account','Account','Account transfers to another account','TRANSFER_TO')")
spark.sql(f"INSERT OVERWRITE TABLE {P}.ontology_mappings VALUES ('m1','Customer','customers','customer_id','Customer'),('m2','Account','accounts','account_id','Account'),('m3','Transaction','transactions','transaction_id','Transaction'),('m4','Device','devices','device_id','Device')")
rows=[]
for cls,tab in [("Customer","customers"),("Account","accounts"),("Transaction","transactions"),("Device","devices")]:
 for f in t(tab).schema.fields: rows.append((f"{cls}.{f.name}",cls,f.name,f.dataType.simpleString(),f"{f.name} on {cls}",f.name))
spark.createDataFrame(rows,["property_id","class_id","property_name","data_type","description","source_column"]).write.mode("overwrite").saveAsTable(f"{P}.ontology_properties")
