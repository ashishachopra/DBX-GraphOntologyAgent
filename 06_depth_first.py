# Databricks notebook source
from traversal_common import traverse
SOURCE_NODE = "C000001"
MAX_DEPTH = 4
run_id = traverse(SOURCE_NODE, "depth_first", MAX_DEPTH, "Customer", max_paths=5000)
print(f"depth-first complete: {run_id}")
