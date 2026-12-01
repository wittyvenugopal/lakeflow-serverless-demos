# Databricks notebook source
# MAGIC %md
# MAGIC # From landed files to the Gold portfolio
# MAGIC Run after both demo batches. The policy changes are scripted, and the county take-up rate comes from the live OpenFEMA API.
# MAGIC
# MAGIC **Demo order:** Landing → Bronze stream → quality gate → Silver current state and history → Gold portfolio.

# COMMAND ----------

dbutils.widgets.text("catalog", "dbw_swift_bricks_sbx")
dbutils.widgets.text("schema_prefix", "dev_venugopal_dabbara_vd_policy")
dbutils.widgets.text("pipeline_id", "e14b4ced-9bd6-4d58-b716-fad0436029c9")

catalog = dbutils.widgets.get("catalog")
prefix = dbutils.widgets.get("schema_prefix")
pipeline_id = dbutils.widgets.get("pipeline_id")
bronze = f"`{catalog}`.`{prefix}_bronze`"
silver = f"`{catalog}`.`{prefix}_silver`"
gold = f"`{catalog}`.`{prefix}_gold`"
landing = f"/Volumes/{catalog}/{prefix}_bronze/landing"

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Show the files landing in Unity Catalog
# MAGIC The serverless notebook lands the OpenFEMA response and one immutable policy file per batch. Open the Volume in Catalog Explorer to show the governed landing location.

# COMMAND ----------

for folder in ("nfip", "policies"):
    display(dbutils.fs.ls(f"{landing}/{folder}"))

display(spark.sql(f"""
    SELECT county, fipsCode AS county_fips, resPenetrationRate AS take_up_rate, asOfDate
    FROM {bronze}.nfip_penetration
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Connect the two files to the Bronze stream
# MAGIC Batch 1 has two events. Batch 2 adds five. Bronze preserves the update at sequence 20, the explicit delete, and the blank ID for inspection.

# COMMAND ----------

display(spark.sql(f"""
    SELECT source_file, count(*) AS events
    FROM {bronze}.policy_events
    GROUP BY source_file
    ORDER BY source_file
"""))

display(spark.sql(f"""
    SELECT source_file, concat('[', policy_id, ']') AS policy_key,
           sequence, op, annual_premium
    FROM {bronze}.policy_events
    ORDER BY source_file, policy_id, sequence DESC
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Show the quality gate
# MAGIC The expectation drops whitespace-only IDs before CDC. The first output locates the rejected record in Bronze. The second reads the pipeline's recorded metric. A dedicated quarantine table is a separate extension.

# COMMAND ----------

display(spark.sql(f"""
    SELECT source_file, concat('[', policy_id, ']') AS policy_key,
           sequence, op, 'policy_id_present' AS violated_rule
    FROM {bronze}.policy_events
    WHERE policy_id IS NULL OR trim(policy_id) = ''
"""))

display(spark.sql(f"""
    SELECT timestamp,
           get_json_object(details, '$.flow_progress.data_quality.dropped_records') AS dropped,
           get_json_object(details, '$.flow_progress.data_quality.expectations') AS expectations,
           get_json_object(details, '$.flow_progress.metrics.num_upserted_rows') AS upserted,
           get_json_object(details, '$.flow_progress.metrics.num_deleted_rows') AS deleted
    FROM event_log('{pipeline_id}')
    WHERE event_type = 'flow_progress'
      AND details LIKE '%policy_id_present%'
    ORDER BY timestamp DESC
    LIMIT 10
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Compare Bronze events with the actual Silver state
# MAGIC Read each policy's event sequence from left to right. P100's sequence 30 wins over sequence 20, P200's delete removes it from Silver, and P300 appears after its insert.

# COMMAND ----------

display(spark.sql(f"""
    WITH history AS (
        SELECT policy_id, transform(
            sort_array(collect_list(named_struct(
                'sequence', sequence, 'operation', op,
                'premium', annual_premium, 'file', source_file
            ))),
            event -> concat(event.sequence, ' ', event.operation, ' · ',
                            coalesce(cast(event.premium AS STRING), '—'), ' · ', event.file)
        ) AS events_in_source_sequence
        FROM {bronze}.policy_events
        WHERE policy_id IS NOT NULL AND trim(policy_id) <> ''
        GROUP BY policy_id
    )
    SELECT history.policy_id, history.events_in_source_sequence,
           current.annual_premium AS actual_silver_premium,
           CASE WHEN current.policy_id IS NULL THEN 'Absent' ELSE 'Present' END AS actual_silver_state
    FROM history
    LEFT JOIN {silver}.policy_current AS current USING (policy_id)
    ORDER BY policy_id
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Show the SCD Type 2 history
# MAGIC The sequence boundaries show when a version started and ended. P100's final version has no end sequence. P200's original version ends at its delete sequence.

# COMMAND ----------

display(spark.sql(f"""
    SELECT policy_id, annual_premium, __START_AT AS from_sequence, __END_AT AS to_sequence,
           __END_AT IS NULL AS is_current
    FROM {silver}.policy_history
    ORDER BY policy_id, __START_AT
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Show the Gold materialized view
# MAGIC The county view aggregates Silver current state and enriches it with the Bronze FEMA reference. The annual premium total changes from 800 to 1,125 across the two batches. In the Lakeflow graph, open the Gold view and its quality metrics, then inspect its inputs in Unity Catalog.

# COMMAND ----------

display(spark.sql(f"""
    SELECT county_fips, county, policy_count, annual_premium_total, flood_insurance_take_up_rate
    FROM {gold}.policy_portfolio_by_county
    ORDER BY county_fips
"""))
