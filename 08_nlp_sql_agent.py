# Minimal Databricks NLP-to-SQL agent for a Databricks notebook/job.
# Requires: databricks-sql-connector, requests; a serving endpoint that accepts
# OpenAI-compatible chat completions; SQL warehouse HTTP path and PAT in env vars.
# Prefer configuring a Genie Agent for a governed UI; this script is a portable demo.
import os, re, json, requests
from databricks import sql

HOST=os.environ["DATABRICKS_SERVER_HOSTNAME"].removeprefix("https://")
HTTP_PATH=os.environ["DATABRICKS_SQL_HTTP_PATH"]
TOKEN=os.environ["DATABRICKS_TOKEN"]
MODEL_URL=os.environ["DATABRICKS_MODEL_SERVING_URL"] # e.g. https://<workspace>/serving-endpoints/<endpoint>/invocations
MODEL_TOKEN=os.environ.get("DATABRICKS_MODEL_SERVING_TOKEN", TOKEN)
ALLOWED={"customers","accounts","transactions","devices","graph_nodes","graph_edges","ontology_classes","ontology_properties","ontology_relationships","ontology_mappings","graph_algorithm_results"}

SYSTEM=f"""You translate user questions into one Databricks SQL SELECT query.
Only query these Unity Catalog tables in graph_demo.core: {', '.join(sorted(ALLOWED))}.
Use fully-qualified names. Never write, modify, delete, insert, merge, call functions,
read secrets, or query system tables. Return JSON only: {{\"sql\":\"...\"}}.
Keep results to at most 200 rows unless the user explicitly asks for aggregates.
The graph uses node IDs C###### (customer), A###### (account), T###### (transaction),
D###### (device). Directed edges are in graph_edges. Ontology metadata is in
ontology_classes, ontology_properties, ontology_relationships and ontology_mappings.
Algorithm outputs are in graph_algorithm_results and are scoped by run_id/algorithm.
"""

def generate_sql(question):
    payload={"messages":[{"role":"system","content":SYSTEM},{"role":"user","content":question}],"temperature":0.0,"max_tokens":700}
    r=requests.post(MODEL_URL,headers={"Authorization":f"Bearer {MODEL_TOKEN}","Content-Type":"application/json"},json=payload,timeout=90)
    r.raise_for_status(); data=r.json()
    raw=data.get("choices",[{}])[0].get("message",{}).get("content","")
    obj=json.loads(raw); query=obj["sql"].strip()
    return validate_sql(query)

def validate_sql(query):
    # Enforce one read-only SELECT and a strict table allowlist before execution.
    q=query.strip().rstrip(";").strip()
    if ";" in q or "--" in q or "/*" in q or "*/" in q: raise ValueError("Only a single SELECT statement is allowed")
    if not re.match(r"(?is)^select\b",q): raise ValueError("Only SELECT queries are allowed")
    if re.search(r"(?is)\b(insert|update|delete|merge|drop|alter|create|replace|copy|grant|revoke|call|execute|use|set)\b",q): raise ValueError("Write or session statements are blocked")
    refs=set(re.findall(r"(?i)(?:graph_demo\.core\.)?([a-z_][a-z0-9_]*)",q))
    # This catches table names but may also collect aliases/columns; require every FROM/JOIN reference allowed.
    tables=re.findall(r"(?i)\b(?:from|join)\s+([a-zA-Z0-9_.`]+)",q)
    for raw in tables:
        table=raw.replace("`","").split(".")[-1].lower()
        if table not in ALLOWED: raise ValueError(f"Table is outside the allowlist: {table}")
    if not tables: raise ValueError("Query must read an approved table")
    if not re.search(r"(?i)\blimit\s+\d+\b",q) and not re.search(r"(?i)\b(group\s+by|count\s*\(|sum\s*\(|avg\s*\()",q): q += " LIMIT 200"
    return q

def ask(question):
    query=generate_sql(question)
    with sql.connect(server_hostname=HOST,http_path=HTTP_PATH,access_token=TOKEN) as conn:
        with conn.cursor() as cur:
            cur.execute(query)
            columns=[d[0] for d in cur.description]
            rows=cur.fetchmany(200)
    return {"question":question,"sql":query,"columns":columns,"rows":[dict(zip(columns,row)) for row in rows]}

if __name__ == "__main__":
    while True:
        q=input("Ask about graph_demo.core (or 'quit'): ").strip()
        if q.lower() in {"quit","exit"}: break
        try: print(json.dumps(ask(q),default=str,indent=2))
        except Exception as e: print(f"Query failed: {e}")
