from pyspark.sql import functions as F
# Weakly connected components over the planted dense-cluster fixture edges.
# Restricting to tagged fixture edges avoids conflating the demo cluster with unrelated random transfers.
from traversal_common import transfers, make_df, persist
import uuid
run=uuid.uuid4().hex
rows=transfers().where(F.col("attributes")["scenario_tag"]=="CLUSTER_FIXTURE").select("src_node_id","dst_node_id").collect()
parent={}
def find(x):
 parent.setdefault(x,x)
 while parent[x]!=x:
  parent[x]=parent[parent[x]]; x=parent[x]
 return x
def union(a,b):
 ra,rb=find(a),find(b)
 if ra!=rb: parent[rb]=ra
for r in rows: union(r.src_node_id,r.dst_node_id)
components={}
for node in list(parent): components.setdefault(find(node),[]).append(node)
data=[]
for members in components.values():
 members=sorted(members); size=len(members)
 for node in members: data.append((node,"Account","CLUSTER_MEMBER",1,members,"cluster_size",float(size)))
persist(make_df(data),"cluster_detection",run)
print("run_id",run,"components",len(components))




