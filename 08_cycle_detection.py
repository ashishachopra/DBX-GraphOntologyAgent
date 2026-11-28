from pyspark.sql import functions as F
# Detect directed cycles in the planted cycle-fixture subgraph using graph_edges.
from traversal_common import transfers, make_df, persist
import uuid
SOURCE_NODE="A000000"; MAX_DEPTH=12
run=uuid.uuid4().hex
rows=transfers().where(F.col("attributes")["scenario_tag"]=="CYCLE_FIXTURE").select("src_node_id","dst_node_id").collect()
adj={}
for r in rows: adj.setdefault(r.src_node_id,[]).append(r.dst_node_id)
# Enumerate simple cycles from each fixture start, canonicalized by rotating to the smallest ID.
cycles=set()
for start in sorted(adj):
 stack=[(start,[start])]
 while stack:
  node,path=stack.pop()
  if len(path)>MAX_DEPTH: continue
  for nxt in adj.get(node,[]):
   if nxt==start and len(path)>1:
    ring=path[:]; pivot=ring.index(min(ring)); cycles.add(tuple(ring[pivot:]+ring[:pivot]))
   elif nxt not in path and nxt>=start: stack.append((nxt,path+[nxt]))
data=[]
for ring in sorted(cycles):
 closed=list(ring)+[ring[0]]
 for j,node in enumerate(ring): data.append((node,"Account","TRANSFER_TO",len(ring),closed,"cycle_length",float(len(ring))))
persist(make_df(data),"cycle_detection",run,SOURCE_NODE)
print("run_id",run,"cycles",len(cycles))




