# Databricks notebook source
# Set SOURCE_NODE to a graph node ID. Fan-in counts distinct incoming relationships to it.
from traversal_common import fan_count
SOURCE_NODE = "A000001"
run_id = fan_count(SOURCE_NODE, "in", "Account")
print(f"fan-in complete: {run_id}")

