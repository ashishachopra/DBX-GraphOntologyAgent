# Heuristic Ponzi-like flow detection on transactions:
# >=10 unique source accounts, >=3 destinations, outflow/inflow >=1.10,
# and both incoming/outgoing transaction sets span <=30 minutes.
# The generator plants 20 x $1,000 inflows then 4 x $6,000 outflows at A000500.
from pyspark.sql import functions as F
from traversal_common import make_df, persist
import uuid
P="graph_demo.core"
t=spark.table(f"{P}.transactions").where(F.col("transaction_type")=="transfer")
incoming=t.select(F.col("counterparty_account_id").alias("account_id"),F.col("account_id").alias("sender_id"),"amount","transaction_ts").groupBy("account_id",F.window("transaction_ts","30 minutes").start.alias("window_start")).agg(F.countDistinct("sender_id").alias("unique_senders"),F.sum("amount").alias("inflow"),F.min("transaction_ts").alias("in_start"),F.max("transaction_ts").alias("in_end"))
outgoing=t.groupBy("account_id",F.window("transaction_ts","30 minutes").start.alias("window_start")).agg(F.countDistinct("counterparty_account_id").alias("unique_recipients"),F.sum("amount").alias("outflow"),F.min("transaction_ts").alias("out_start"),F.max("transaction_ts").alias("out_end"))
candidates=(incoming.join(outgoing,["account_id","window_start"]).withColumn("ratio",F.col("outflow")/F.when(F.col("inflow")==0,F.lit(None)).otherwise(F.col("inflow"))).withColumn("span_minutes",(F.greatest("in_end","out_end").cast("long")-F.least("in_start","out_start").cast("long"))/60.0).where((F.col("unique_senders")>=10)&(F.col("unique_recipients")>=3)&(F.col("ratio")>=1.10)&(F.col("span_minutes")<=30)))
run=uuid.uuid4().hex
stats=candidates.select("account_id","unique_senders","unique_recipients","inflow","outflow","ratio","span_minutes").collect()
data=[]
for r in stats:
 vals=[("ponzi_out_in_ratio",float(r.ratio)),("unique_inbound_sources",float(r.unique_senders)),("unique_outbound_recipients",float(r.unique_recipients)),("inflow_amount",float(r.inflow)),("outflow_amount",float(r.outflow)),("window_minutes",float(r.span_minutes))]
 for metric,value in vals: data.append((r.account_id,"Account","PONZI_LIKE_FLOW",1,[r.account_id],metric,value))
persist(make_df(data),"ponzi_detection",run)
print("run_id",run,"candidates",len(stats))

