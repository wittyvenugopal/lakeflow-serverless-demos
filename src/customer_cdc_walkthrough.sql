-- Databricks notebook source
-- MAGIC %md
-- MAGIC # AUTO CDC in SQL: current state and history
-- MAGIC Run this notebook cell by cell on Swift serverless or a SQL warehouse. Use a fresh demo schema to replay both arrivals. After each insert cell, run a normal update of the bundle's **customer-cdc-sql** pipeline. Run the comparison cells after the second update.
-- MAGIC
-- MAGIC All events describe the same mock customer. `event_at` is business time, and `event_id` is the producer's tie-breaker. The pipeline sequences by `STRUCT(event_at, event_id)`, so validity boundaries carry both values.

-- COMMAND ----------

USE CATALOG dbw_swift_bricks_sbx;

-- COMMAND ----------

USE SCHEMA dev_venugopal_dabbara_vd_cdc_sql;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS customer_events (
  customer_id STRING,
  segment STRING,
  login_date_time TIMESTAMP,
  event_at TIMESTAMP,
  event_id INT
) USING DELTA;

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## 1. Initial arrival
-- MAGIC Land Basic at 09:00 and Gold at 11:00. Run the pipeline after this cell. The first history preview should show Basic ending at 11:00 and Gold still open. The insert skips event IDs already present so a retry leaves the source append-only.

-- COMMAND ----------

INSERT INTO customer_events
SELECT incoming.customer_id, incoming.segment, incoming.login_date_time,
       incoming.event_at, incoming.event_id
FROM VALUES
  ('C001', 'Basic', TIMESTAMP '2026-12-02 09:00:00Z', TIMESTAMP '2026-12-02 09:00:00Z', 10),
  ('C001', 'Gold',  TIMESTAMP '2026-12-02 09:00:00Z', TIMESTAMP '2026-12-02 11:00:00Z', 30)
AS incoming(customer_id, segment, login_date_time, event_at, event_id)
LEFT ANTI JOIN customer_events AS existing USING (customer_id, event_id);

-- COMMAND ----------

SELECT segment, login_date_time, __START_AT, __END_AT
FROM customer_history_selective
ORDER BY __START_AT;

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## 2. Late event, timestamp tie, and a login-only change
-- MAGIC Silver at 10:00 arrives after the first update. Platinum at 11:00 shares Gold's timestamp, and event 31 wins over event 30. The 12:00 event changes only the login timestamp. Run the pipeline again after this cell.

-- COMMAND ----------

INSERT INTO customer_events
SELECT incoming.customer_id, incoming.segment, incoming.login_date_time,
       incoming.event_at, incoming.event_id
FROM VALUES
  ('C001', 'Silver',   TIMESTAMP '2026-12-02 09:00:00Z', TIMESTAMP '2026-12-02 10:00:00Z', 20),
  ('C001', 'Platinum', TIMESTAMP '2026-12-02 09:00:00Z', TIMESTAMP '2026-12-02 11:00:00Z', 31),
  ('C001', 'Platinum', TIMESTAMP '2026-12-02 12:00:00Z', TIMESTAMP '2026-12-02 12:00:00Z', 40)
AS incoming(customer_id, segment, login_date_time, event_at, event_id)
LEFT ANTI JOIN customer_events AS existing USING (customer_id, event_id);

-- COMMAND ----------

SELECT CASE WHEN event_id IN (10, 30) THEN 1 ELSE 2 END AS arrival_batch,
       customer_id, segment, event_at, event_id, login_date_time
FROM customer_events
ORDER BY arrival_batch, event_at, event_id;

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## 3. Compare Type 1 and Type 2
-- MAGIC Type 1 serves the latest customer state. Type 2 inserts the late Silver version into its historical position. Expand the structs or read their flattened fields below. Gold ends at (11:00, 31) and Platinum starts at that same sequence. A null end marks the current row.

-- COMMAND ----------

SELECT * FROM customer_current ORDER BY customer_id;

-- COMMAND ----------

WITH history AS (
  SELECT 'Track every column' AS rule, * FROM customer_history_all
  UNION ALL
  SELECT 'Ignore login changes for history' AS rule, * FROM customer_history_selective
)
SELECT rule, customer_id, segment, login_date_time,
       __START_AT.event_at AS start_at, __START_AT.event_id AS start_event,
       __END_AT.event_at AS end_at, __END_AT.event_id AS end_event,
       __END_AT IS NULL AS is_current
FROM history
ORDER BY rule, start_at, start_event;

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## 4. Compare the two exclusion clauses
-- MAGIC `TRACK HISTORY ON * EXCEPT (login_date_time)` keeps the login column and updates it in place when only login changes. `COLUMNS * EXCEPT (..., login_date_time)` leaves the login column out of the target entirely. Compare the version counts and the output schema.

-- COMMAND ----------

SELECT 'Track every column' AS rule, count(*) AS versions FROM customer_history_all
UNION ALL
SELECT 'Ignore login changes for history', count(*) FROM customer_history_selective
UNION ALL
SELECT 'Omit login from the target', count(*) FROM customer_history_no_login;

-- COMMAND ----------

SELECT * FROM customer_history_no_login ORDER BY __START_AT;
