# NLP-to-SQL assistant demo. Requires requests and databricks-sql-connector.
# Environment: DATABRICKS_SERVER_HOSTNAME, DATABRICKS_SQL_HTTP_PATH, DATABRICKS_TOKEN,
# DATABRICKS_MODEL_SERVING_URL (OpenAI-compatible chat endpoint).
import os,re,json,requests
from databricks import sql
HOST=os.environ["DATABRICKS_SERVER_HOSTNAME"].removeprefix("https://"); PATH=os.environ["DATABRICKS_SQL_HTTP_PATH"]; TOKEN=os.environ["DATABRICKS_TOKEN"]
URL=os.environ["DATABRICKS_MODEL_SERVING_URL"]; MODEL_TOKEN=os.getenv("DATABRICKS_MODEL_SERVING_TOKEN",TOKEN)
ALLOWED={"customers","accounts","transactions","devices","graph_nodes","graph_edges","ontology_classes","ontology_properties","ontology_relationships","ontology_mappings","graph_algorithm_results"}
SYSTEM=f"Translate the question into one Databricks SQL SELECT query using only graph_demo.core tables: {sorted(ALLOWED)}. Return JSON {{\"sql\":\"...\"}} only. Never write data. Limit non-aggregate queries to 200 rows. The graph has directed account transfer edges in graph_edges where relationship='TRANSFER_TO'. Ontology metadata is in ontology_* tables. Detection and traversal outputs are in graph_algorithm_results; filter by algorithm and run_id."
def validate(q):
 q=q.strip().rstrip(";").strip()
 if ";" in q or "--" in q or "/*" in q or not re.match(r"(?is)^select\b",q): raise ValueError("Only one SELECT statement is permitted")
 if re.search(r"(?is)\b(insert|update|delete|merge|drop|alter|create|replace|copy|grant|revoke|call|execute|use|set)\b",q): raise ValueError("Write/session operation blocked")
 refs=re.findall(r"(?i)\b(?:from|join)\s+([\w.`]+)",q)
 if not refs: raise ValueError("Query must reference an approved table")
 for ref in refs:
  parts=ref.replace("`","").lower().split(".")
  if parts[-1] not in ALLOWED or (len(parts)>1 and ".".join(parts[-3:])!="graph_demo.core."+parts[-1]): raise ValueError("Table outside allowlist")
 if not re.search(r"(?i)\blimit\s+\d+\b",q) and not re.search(r"(?i)\b(group\s+by|count\s*\(|sum\s*\(|avg\s*\()",q): q+=" LIMIT 200"
 return q
def ask(question):
 r=requests.post(URL,headers={"Authorization":f"Bearer {MODEL_TOKEN}","Content-Type":"application/json"},json={"messages":[{"role":"system","content":SYSTEM},{"role":"user","content":question}],"temperature":0,"max_tokens":700},timeout=90); r.raise_for_status()
 q=validate(json.loads(r.json()["choices"][0]["message"]["content"])["sql"])
 with sql.connect(server_hostname=HOST,http_path=PATH,access_token=TOKEN) as c:
  with c.cursor() as cur: cur.execute(q); cols=[d[0] for d in cur.description]; rows=cur.fetchmany(200)
 return {"sql":q,"columns":cols,"rows":[dict(zip(cols,row)) for row in rows]}
if __name__=="__main__":
 while True:
  q=input("Ask about graph_demo.core (quit to exit): ").strip()
  if q.lower() in {"quit","exit"}: break
  try: print(json.dumps(ask(q),default=str,indent=2))
  except Exception as e: print("Query failed:",e)
