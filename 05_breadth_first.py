# Databricks notebook source
from traversal_common import traverse
SOURCE_NODE = "C000001"
MAX_DEPTH = 4
run_id = traverse(SOURCE_NODE, "breadth_first", MAX_DEPTH, "Customer", max_paths=5000)
print(f"breadth-first complete: {run_id}")
