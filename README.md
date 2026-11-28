# Databricks graph, ontology, and detection starter

Run files in numeric order:
1. `00_ddl.sql` creates Delta tables in catalog `graph_demo`, schema `core` (edit all `CATALOG`/`SCHEMA` constants if needed).
2. `01_generate_data.py` writes exactly 200,000 records to each base table. Customer, account, device, transaction, and counterparty IDs cross-reference valid rows.
3. `02_build_graph_ontology.py` creates typed nodes/edges and ontology classes, properties, relationships, and mappings.
4. Run any independent job from `03` to `10`. Outputs append to `graph_algorithm_results`; each prints its `run_id`.
5. Configure the NLP agent via `11_nlp_sql_agent.py` or use the Genie configuration in `12_genie_agent_config.py` to create a governed Genie Agent in your workspace.

## Planted patterns and detectors

The generator embeds labeled cases in transactions:
- `CYCLE_FIXTURE`: eight account transfers form a directed ring A000000 -> ... -> A000007 -> A000000.
- `CLUSTER_FIXTURE`: sixty directed transfers connect a dense, strongly connected set of ten accounts A000100-A000109.
- `PONZI_IN_FIXTURE` / `PONZI_OUT_FIXTURE`: twenty distinct source accounts send $1,000 each into A000500, followed in the same 30-minute period by four $6,000 outflows to distinct accounts (1.2 outflow/inflow ratio).

The graph builder materializes direct `Account -TRANSFER_TO-> Account` edges with amount, timestamp, and scenario tag in edge attributes. `08_cycle_detection.py` detects directed cycles from the cycle-tagged graph subgraph; `09_cluster_detection.py` computes weakly connected components in the cluster-tagged subgraph. These fixture-scoped filters make the planted test signals reproducible and avoid random background transfers merging into the demo cluster. `10_ponzi_detection.py` independently detects flow behavior using rolling 30-minute aggregates and thresholds: at least 10 unique senders, 3 recipients, outflow/inflow >= 1.10. It does not depend on fixture tags.

## Existing graph jobs

- `03_fan_in.py` and `04_fan_out.py`: incoming/outgoing account transfer degree.
- `05_breadth_first.py`, `06_depth_first.py`: bounded traversal from A000000.
- `07_deep_traversal.py`: bounded traversal to depth 8.
- `08` through `10`: cycle, cluster, Ponzi-like detection.

Example query:
```sql
SELECT * FROM graph_demo.core.graph_algorithm_results
WHERE run_id = '<printed-run-id>' ORDER BY depth, reached_node_id;
```

Each row has `algorithm`, `source_node_id`, `reached_node_id`, `path`, `metric_name`, and `metric_value`. Cycle results include closed paths and cycle length; cluster results include component members and size; Ponzi results include flow ratio, inbound/outbound distinct counts, amounts, and time window. Result writes are append-only. The generator overwrites base tables when rerun.

## Running notes

Import the folder as a Databricks Repo or add it to the notebook Python path so the jobs can import `traversal_common.py`. DFS and the two fixture detectors collect their bounded edge subgraphs to the driver; their fixture sizes are intentionally small. The general BFS/DFS traversal indexes account-transfer edges on the driver too, so keep depth/path settings bounded for larger production graphs. These are synthetic demonstration heuristics, not financial crime adjudication rules.

The custom NLP SQL agent requires a compatible OpenAI-style Databricks Model Serving endpoint plus a SQL warehouse. Set `DATABRICKS_SERVER_HOSTNAME`, `DATABRICKS_SQL_HTTP_PATH`, `DATABRICKS_TOKEN`, and `DATABRICKS_MODEL_SERVING_URL`; install `requests` and `databricks-sql-connector`. Review permissions and endpoint request format before deployment. The Genie configuration file includes table scope and example questions; create the Genie Agent and choose a warehouse in the Databricks workspace.
