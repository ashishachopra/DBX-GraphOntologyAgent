# Example Genie Agent asset scope and representative questions.
# Use the Databricks UI to create/configure the Genie Agent on the UC tables below.
# Agent setup is intentionally declarative; workspace IDs/warehouse selection are account-specific.
TABLES = [
    "graph_demo.core.customers", "graph_demo.core.accounts",
    "graph_demo.core.transactions", "graph_demo.core.devices",
    "graph_demo.core.graph_nodes", "graph_demo.core.graph_edges",
    "graph_demo.core.ontology_classes", "graph_demo.core.ontology_properties",
    "graph_demo.core.ontology_relationships", "graph_demo.core.ontology_mappings",
    "graph_demo.core.graph_algorithm_results",
]
EXAMPLE_QUESTIONS = [
    "How many transactions does customer C000001 have and what is the total amount?",
    "Which accounts are connected to transaction T000001?",
    "What does the ontology say about the MADE_TRANSACTION relationship?",
    "Show the latest breadth_first run and the deepest paths it found.",
    "Which customers have more than one device?",
]
INSTRUCTIONS = """Use the approved Unity Catalog tables only. Join customer_id, account_id,
transaction_id, and device_id only according to the declared keys. For graph questions,
use graph_edges.src_node_id/dst_node_id and relationship. For ontology questions, explain
classes, properties, mappings, and relationship semantics. Algorithm rows are separated by
run_id and algorithm. Prefer aggregate SQL for counts and sums; show the SQL result source."""
