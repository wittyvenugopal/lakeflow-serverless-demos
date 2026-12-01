# Databricks notebook source
from pyspark import pipelines as dp
from pyspark.sql import functions as F

catalog = spark.conf.get("demo_catalog")
bronze = spark.conf.get("demo_bronze")
gold = spark.conf.get("demo_gold")
landing = spark.conf.get("demo_landing")
events_table = f"{catalog}.{bronze}.policy_events"

@dp.table(name=events_table)
def policy_events():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .schema("policy_id STRING, sequence LONG, op STRING, customer_id INT, "
                "quote_id INT, annual_premium DECIMAL(12,2), county_fips STRING, "
                "effective_date DATE, policy_status STRING")
        .load(f"{landing}/policies")
        .select("*", F.col("_metadata.file_name").alias("source_file"))
    )

@dp.table(name=f"{catalog}.{bronze}.nfip_penetration")
def nfip_penetration():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .load(f"{landing}/nfip")
    )

@dp.temporary_view
@dp.expect_or_drop("policy_id_present", "policy_id IS NOT NULL AND trim(policy_id) <> ''")
def valid_policy_events():
    return spark.readStream.table(events_table)

dp.create_streaming_table("policy_current")
dp.create_auto_cdc_flow(
    target="policy_current",
    source="valid_policy_events",
    keys=["policy_id"],
    sequence_by=F.col("sequence"),
    apply_as_deletes=F.expr("op = 'DELETE'"),
    except_column_list=["op", "sequence", "source_file"],
    stored_as_scd_type=1,
)

dp.create_streaming_table("policy_history")
dp.create_auto_cdc_flow(
    target="policy_history",
    source="valid_policy_events",
    keys=["policy_id"],
    sequence_by=F.col("sequence"),
    apply_as_deletes=F.expr("op = 'DELETE'"),
    except_column_list=["op", "sequence", "source_file"],
    stored_as_scd_type=2,
)

@dp.materialized_view(name=f"{catalog}.{gold}.policy_portfolio_by_county")
@dp.expect("county_reference_matched", "flood_insurance_take_up_rate IS NOT NULL")
@dp.expect_or_fail("portfolio_totals_valid", "policy_count > 0 AND annual_premium_total >= 0")
def policy_portfolio_by_county():
    portfolio = spark.read.table("policy_current").groupBy("county_fips").agg(
        F.count("*").alias("policy_count"),
        F.sum("annual_premium").alias("annual_premium_total"),
    )
    reference = spark.read.table(f"{catalog}.{bronze}.nfip_penetration").select(
        F.col("fipsCode").alias("county_fips"),
        F.col("county"),
        F.col("resPenetrationRate").cast("double").alias("flood_insurance_take_up_rate"),
    )
    return portfolio.join(reference, "county_fips", "left")
