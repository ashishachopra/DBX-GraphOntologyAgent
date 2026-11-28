from pyspark.sql import functions as F, types as T
from datetime import datetime, timezone
import uuid
CATALOG,SCHEMA="graph_demo","core"; P=f"{CATALOG}.{SCHEMA}"; RESULT=f"{P}.graph_algorithm_results"
def transfers(): return spark.table(f"{P}.graph_edges").where(F.col("relationship")=="TRANSFER_TO").select("src_node_id","src_type","relationship","dst_node_id","dst_type","event_ts","weight","attributes")
def persist(rows,algorithm,run_id,source=None,source_type="Account"):
 # rows: reached_node_id/type, relationship, depth, path, metric_name/value
 now=datetime.now(timezone.utc).replace(tzinfo=None)
 out=rows.withColumn("run_id",F.lit(run_id)).withColumn("algorithm",F.lit(algorithm)).withColumn("source_node_id",F.lit(source)).withColumn("source_node_type",F.lit(source_type)).withColumn("computed_at",F.lit(now).cast("timestamp"))
 out.select("run_id","algorithm","source_node_id","source_node_type","reached_node_id","reached_node_type","relationship","depth","path","metric_name","metric_value","computed_at").write.mode("append").saveAsTable(RESULT)
def make_df(data):
 schema=T.StructType([T.StructField("reached_node_id",T.StringType()),T.StructField("reached_node_type",T.StringType()),T.StructField("relationship",T.StringType()),T.StructField("depth",T.IntegerType()),T.StructField("path",T.ArrayType(T.StringType())),T.StructField("metric_name",T.StringType()),T.StructField("metric_value",T.DoubleType())])
 return spark.createDataFrame(data,schema)
def run_fan(source,direction):
 run=uuid.uuid4().hex; e=transfers()
 q=e.where((F.col("src_node_id")==source) if direction=="out" else (F.col("dst_node_id")==source))
 if direction=="in": q=q.select(F.col("src_node_id").alias("reached_node_id"),F.col("src_type").alias("reached_node_type"),"relationship")
 else: q=q.select(F.col("dst_node_id").alias("reached_node_id"),F.col("dst_type").alias("reached_node_type"),"relationship")
 n=q.count(); rows=q.withColumn("depth",F.lit(1)).withColumn("path",F.array(F.lit(source),F.col("reached_node_id"))).withColumn("metric_name",F.lit(f"fan_{direction}_degree")).withColumn("metric_value",F.lit(float(n)))
 persist(rows,"fan_"+direction,run,source); return run
def run_walk(source,algorithm,max_depth=4,max_paths=5000):
 run=uuid.uuid4().hex; es=transfers().cache(); adjacency={}
 for r in es.toLocalIterator(): adjacency.setdefault(r.src_node_id,[]).append((r.dst_node_id,r.relationship))
 for k in adjacency: adjacency[k].sort(reverse=True)
 found=[]
 if algorithm=="depth_first":
  stack=[(source,[source])]
  while stack and len(found)<max_paths:
   node,path=stack.pop(); depth=len(path)-1
   if depth: found.append((node,"Account","TRANSFER_TO",depth,path,"path_length",float(depth)))
   if depth<max_depth:
    for dest,_ in adjacency.get(node,[]):
     if dest not in path: stack.append((dest,path+[dest]))
 else:
  frontier=[(source,[source])]
  for depth in range(1,max_depth+1):
   nxt=[]
   for node,path in frontier:
    for dest,_ in adjacency.get(node,[]):
     if dest not in path and len(found)+len(nxt)<max_paths: nxt.append((dest,path+[dest]))
   if not nxt: break
   found.extend((n,"Account","TRANSFER_TO",depth,p,"path_length",float(depth)) for n,p in nxt); frontier=nxt
 persist(make_df(found),algorithm,run,source); es.unpersist(); return run
