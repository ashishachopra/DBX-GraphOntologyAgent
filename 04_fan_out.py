# Databricks notebook source
from traversal_common import fan_count
SOURCE_NODE = "C000001"
run_id = fan_count(SOURCE_NODE, "out", "Customer")
print(f"fan-out complete: {run_id}")
