-- Run in a Databricks SQL warehouse or notebook. Replace catalog/schema if needed.
CREATE CATALOG IF NOT EXISTS graph_demo;
CREATE SCHEMA IF NOT EXISTS graph_demo.core;
USE CATALOG graph_demo;
USE SCHEMA core;

CREATE TABLE IF NOT EXISTS customers (
  customer_id STRING NOT NULL, first_name STRING, last_name STRING, email STRING,
  phone STRING, segment STRING, country STRING, created_at TIMESTAMP, risk_tier STRING
) USING DELTA;
CREATE TABLE IF NOT EXISTS accounts (
  account_id STRING NOT NULL, customer_id STRING NOT NULL, account_type STRING,
  currency STRING, opened_at TIMESTAMP, status STRING, balance DECIMAL(18,2)
) USING DELTA;
CREATE TABLE IF NOT EXISTS transactions (
  transaction_id STRING NOT NULL, account_id STRING NOT NULL,
  counterparty_account_id STRING NOT NULL, customer_id STRING NOT NULL,
  transaction_ts TIMESTAMP, transaction_type STRING, amount DECIMAL(18,2), currency STRING,
  channel STRING, merchant_id STRING, country STRING, risk_score DOUBLE
) USING DELTA;
CREATE TABLE IF NOT EXISTS devices (
  device_id STRING NOT NULL, customer_id STRING NOT NULL, device_type STRING,
  os STRING, first_seen TIMESTAMP, last_seen TIMESTAMP, ip_country STRING,
  trusted BOOLEAN, device_fingerprint STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS graph_nodes (
  node_id STRING NOT NULL, node_type STRING NOT NULL, label STRING,
  customer_id STRING, account_id STRING, transaction_id STRING, device_id STRING,
  attributes MAP<STRING, STRING>
) USING DELTA;
CREATE TABLE IF NOT EXISTS graph_edges (
  edge_id STRING NOT NULL, src_node_id STRING NOT NULL, src_type STRING NOT NULL,
  relationship STRING NOT NULL, dst_node_id STRING NOT NULL, dst_type STRING NOT NULL,
  event_ts TIMESTAMP, weight DOUBLE, attributes MAP<STRING, STRING>
) USING DELTA;

CREATE TABLE IF NOT EXISTS ontology_classes (
  class_id STRING NOT NULL, class_name STRING NOT NULL, description STRING,
  parent_class_id STRING, source_table STRING, source_key STRING
) USING DELTA;
CREATE TABLE IF NOT EXISTS ontology_properties (
  property_id STRING NOT NULL, class_id STRING NOT NULL, property_name STRING NOT NULL,
  data_type STRING, description STRING, source_column STRING
) USING DELTA;
CREATE TABLE IF NOT EXISTS ontology_relationships (
  relationship_id STRING NOT NULL, relationship_name STRING NOT NULL,
  source_class_id STRING NOT NULL, target_class_id STRING NOT NULL,
  description STRING, graph_edge_type STRING
) USING DELTA;
CREATE TABLE IF NOT EXISTS ontology_mappings (
  mapping_id STRING NOT NULL, class_id STRING NOT NULL, source_table STRING NOT NULL,
  source_key STRING NOT NULL, graph_node_type STRING NOT NULL
) USING DELTA;

-- Traversal outputs. Each run is append-only and identified by run_id.
CREATE TABLE IF NOT EXISTS graph_algorithm_results (
  run_id STRING, algorithm STRING, source_node_id STRING, source_node_type STRING,
  reached_node_id STRING, reached_node_type STRING, relationship STRING,
  depth INT, path ARRAY<STRING>, metric_name STRING, metric_value DOUBLE,
  computed_at TIMESTAMP
) USING DELTA;
