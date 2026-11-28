# Shared traversal implementation. Import from each algorithm notebook/job.
from pyspark.sql import functions as F, types as T
from datetime import datetime, timezone
import uuid

CATALOG, SCHEMA = "graph_demo", "core"
P = f"{CATALOG}.{SCHEMA}"
RESULT = f"{P}.graph_algorithm_results"

def edge_df(direction="out"):
    e=spark.table(f"{P}.graph_edges")
    if direction == "in":
        return e.select(F.col("dst_node_id").alias("src_node_id"),F.col("dst_type").alias("src_type"),F.col("relationship"),F.col("src_node_id").alias("dst_node_id"),F.col("src_type").alias("dst_type"),"weight")
    return e.select("src_node_id","src_type","relationship","dst_node_id","dst_type","weight")

def save_metrics(df, algo, source, source_type, run_id):
    now=datetime.now(timezone.utc).replace(tzinfo=None)
    out=(df.withColumn("run_id",F.lit(run_id)).withColumn("algorithm",F.lit(algo))
       .withColumn("source_node_id",F.lit(source)).withColumn("source_node_type",F.lit(source_type))
       .withColumn("computed_at",F.lit(now).cast("timestamp")))
    out.select("run_id","algorithm","source_node_id","source_node_type","reached_node_id","reached_node_type","relationship","depth","path","metric_name","metric_value","computed_at").write.mode("append").saveAsTable(RESULT)

def fan_count(source, direction, source_type="Customer"):
    run=uuid.uuid4().hex
    edges=edge_df(direction).filter(F.col("src_node_id")==source)
    cnt=edges.count()
    row=edges.select(F.col("dst_node_id").alias("reached_node_id"),F.col("dst_type").alias("reached_node_type"),"relationship").withColumn("depth",F.lit(1)).withColumn("path",F.array(F.lit(source),F.col("reached_node_id")))
    row=row.withColumn("metric_name",F.lit("fan_out_degree" if direction=="out" else "fan_in_degree")).withColumn("metric_value",F.lit(float(cnt)))
    save_metrics(row,"fan_out" if direction=="out" else "fan_in",source,source_type,run)
    return run

def traverse(source, algorithm, max_depth=4, source_type="Customer", max_paths=5000):
    """Bounded simple-path traversal. BFS expands level by level; DFS uses an explicit stack.
    Both are scoped to one source and limit each level to max_paths to bound output size.
    """
    run=uuid.uuid4().hex
    edges=edge_df("out").cache()
    schema=T.StructType([T.StructField("node_id",T.StringType()),T.StructField("node_type",T.StringType()),T.StructField("relationship",T.StringType()),T.StructField("depth",T.IntegerType()),T.StructField("path",T.ArrayType(T.StringType()))])
    frontier=spark.createDataFrame([(source,source_type,"START",0,[source])],schema)
    all_rows=[]
    if algorithm == "breadth_first":
        for depth in range(1,max_depth+1):
            nxt=(frontier.alias("f").join(edges.alias("e"),F.col("f.node_id")==F.col("e.src_node_id"),"inner")
                .where(~F.array_contains(F.col("f.path"),F.col("e.dst_node_id")))
                .select(F.col("e.dst_node_id").alias("node_id"),F.col("e.dst_type").alias("node_type"),F.col("e.relationship").alias("relationship"),F.lit(depth).alias("depth"),F.concat(F.col("f.path"),F.array(F.col("e.dst_node_id"))).alias("path"))
                .limit(max_paths))
            if not nxt.take(1): break
            all_rows.append(nxt); frontier=nxt
    elif algorithm == "depth_first":
        # Materialize adjacency on the driver for true bounded DFS from one source.
        # Keep max_paths bounded because this uses driver memory for the edge index.
        adjacency={}
        for r in edges.toLocalIterator():
            adjacency.setdefault(r["src_node_id"], []).append((r["dst_node_id"],r["dst_type"],r["relationship"]))
        for key in adjacency:
            adjacency[key].sort(key=lambda item: item[0], reverse=True)
        stack=[(source,source_type,"START",[source])]
        discovered=[]
        while stack and len(discovered) < max_paths:
            node,node_type,rel,path=stack.pop()
            depth=len(path)-1
            if depth:
                discovered.append((node,node_type,rel,depth,path))
            if depth >= max_depth: continue
            for dst,dst_type,edge_rel in adjacency.get(node,[]):
                if dst not in path:
                    stack.append((dst,dst_type,edge_rel,path+[dst]))
        dfs_schema=T.StructType([T.StructField("node_id",T.StringType()),T.StructField("node_type",T.StringType()),T.StructField("relationship",T.StringType()),T.StructField("depth",T.IntegerType()),T.StructField("path",T.ArrayType(T.StringType()))])
        all_rows=[spark.createDataFrame(discovered,dfs_schema)] if discovered else []
    else:
        raise ValueError("algorithm must be breadth_first or depth_first")
    if all_rows:
        reached=all_rows[0]
        for x in all_rows[1:]: reached=reached.unionByName(x)
        reached=(reached.withColumnRenamed("node_id","reached_node_id").withColumnRenamed("node_type","reached_node_type")
          .withColumn("metric_name",F.lit("path_length")).withColumn("metric_value",F.col("depth").cast("double")))
    else:
        reached=spark.createDataFrame([],T.StructType([T.StructField("reached_node_id",T.StringType()),T.StructField("reached_node_type",T.StringType()),T.StructField("relationship",T.StringType()),T.StructField("depth",T.IntegerType()),T.StructField("path",T.ArrayType(T.StringType())),T.StructField("metric_name",T.StringType()),T.StructField("metric_value",T.DoubleType())]))
    save_metrics(reached,algorithm,source,source_type,run)
    edges.unpersist()
    return run

