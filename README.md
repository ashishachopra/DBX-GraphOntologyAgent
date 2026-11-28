# Databricks Graph + Ontology Demo

Runnable starter package for a Unity Catalog workspace. Uses managed Delta tables and PySpark; no graph-specific runtime is required. Sample data is synthetic and contains no real personal data.

## Execution order

1. In a Databricks SQL editor or notebook, run `00_ddl.sql`. Change `graph_demo` / `core` in the DDL and all Python files if you use another catalog/schema. You need permission to create a catalog/schema and tables; alternatively remove the `CREATE CATALOG` line and target an existing catalog/schema.
2. Import and run `01_generate_data.py` as a Databricks Python notebook. It writes exactly 200,000 rows to each of `customers`, `accounts`, `transactions`, and `devices`. IDs are deliberately aligned: customer C000001 owns account A000001 and device D000001; transaction T000001 belongs to that customer and references valid source and destination accounts.
3. Run `02_build_graph_ontology.py`. This builds `graph_nodes`, `graph_edges`, `ontology_classes`, `ontology_properties`, `ontology_relationships`, and `ontology_mappings`.
4. Put this folder on the Python path (or import the files into the same Databricks Repo directory), then run any algorithm notebook from `03` through `07`. Change `SOURCE_NODE`; traversal defaults use `C000001`, and fan-in defaults to account `A000001`. All outputs append to `graph_algorithm_results` and include a `run_id`.

The graph uses directed edges: `Customer -OWNS-> Account`, `Customer -USES_DEVICE-> Device`, `Customer -MADE_TRANSACTION-> Transaction`, and `Transaction -FROM_ACCOUNT/TO_ACCOUNT-> Account`. Ontology tables describe classes, properties, and edge semantics and map those terms to source tables and graph node types.

## Algorithm semantics

- `03_fan_in.py`: count incoming edges to the specified node.
- `04_fan_out.py`: count outgoing edges from the specified node.
- `05_breadth_first.py`: level-order simple-path traversal from the source.
- `06_depth_first.py`: depth-first simple-path traversal from the source.
- `07_deep_traversal.py`: multi-hop breadth-first path exploration with default depth 8.

Traversal output is bounded to `max_paths=5000` paths at each level and `MAX_DEPTH`. Increase these only after sizing your cluster and desired result volume. Fan counts store the count as a repeated `metric_value` for each adjacent edge. Traversal rows have reached node, path, depth, and path-length metric. Query a run with:

```sql
SELECT * FROM graph_demo.core.graph_algorithm_results
WHERE run_id = '<printed-run-id>' ORDER BY depth;
```

## NLP agent

`08_nlp_sql_agent.py` is a small interactive example using a Databricks SQL warehouse and an OpenAI-compatible Databricks Model Serving endpoint. Configure environment variables `DATABRICKS_SERVER_HOSTNAME`, `DATABRICKS_SQL_HTTP_PATH`, `DATABRICKS_TOKEN`, and `DATABRICKS_MODEL_SERVING_URL` (and optionally `DATABRICKS_MODEL_SERVING_TOKEN`). Install `databricks-sql-connector` and `requests` in its job environment. It translates a question to one SELECT, checks the referenced tables against an allowlist, executes it, and returns the SQL and rows. Review model endpoint request/response compatibility for the chosen endpoint before deployment.

For a production user-facing NLP experience, configure a Databricks Genie Agent over these UC tables/views, add descriptions and example SQL, and select a Pro or Serverless SQL warehouse. The current documented limit is 50 tables/views per Genie Agent, so these 11 tables fit. Grant users only the `SELECT` access they need. A Genie Agent avoids maintaining a custom SQL-generating loop.

## Operational notes

- `CREATE TABLE` DDL uses Delta. Primary/foreign keys are not enforced; the generator keeps the references valid by construction.
- Each data generator write is an overwrite, while algorithm results are append-only. Re-run algorithms to get a new `run_id`; truncate result rows deliberately if you want to reset history.
- Depth-first traversal builds an adjacency index on the driver, so keep it scoped and bounded; breadth-first traversal expands in Spark. Neither job is intended for unbounded all-path analysis.


