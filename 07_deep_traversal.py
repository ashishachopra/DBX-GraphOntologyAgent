# Databricks notebook source
# Deep traversal: bounded multi-hop path exploration, default depth 8.
from traversal_common import traverse
SOURCE_NODE = "C000001"
MAX_DEPTH = 8
run_id = traverse(SOURCE_NODE, "breadth_first", MAX_DEPTH, "Customer", max_paths=5000)
# Label the result as deep traversal for easier filtering in the shared results table.
spark.sql(f"UPDATE graph_demo.core.graph_algorithm_results SET algorithm='deep_traversal' WHERE run_id='{run_id}'")
print(f"deep traversal complete: {run_id}")
