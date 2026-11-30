# Databricks notebook source
import json
import urllib.request

dbutils.widgets.text("landing", "")
dbutils.widgets.dropdown("batch", "1", ["1", "2"])
landing = dbutils.widgets.get("landing")
batch = dbutils.widgets.get("batch")

def event(policy_id, sequence, op, customer=None, quote=None, premium=None, county=None):
    return dict(
        policy_id=policy_id, sequence=sequence, op=op, customer_id=customer,
        quote_id=quote, annual_premium=premium, county_fips=county,
        effective_date="2026-01-01", policy_status="Active",
    )

def land(directory, name, rows):
    dbutils.fs.mkdirs(directory)
    payload = "".join(json.dumps(row) + "\n" for row in rows)
    dbutils.fs.put(f"{directory}/{name}", payload, False)
    print(f"Landed {len(rows)} records in {directory}/{name}")

def exists(directory, name):
    dbutils.fs.mkdirs(directory)
    return any(file.name == name for file in dbutils.fs.ls(directory))

if not exists(f"{landing}/nfip", "reference.jsonl"):
    url = ("https://www.fema.gov/api/open/v1/NfipResidentialPenetrationRates"
           "?%24filter=fipsCode%20eq%20%2748201%27&%24top=1")
    with urllib.request.urlopen(url, timeout=20) as response:
        records = json.load(response)["NfipResidentialPenetrationRates"]
    if not records:
        raise RuntimeError("OpenFEMA returned an empty sample")
    land(f"{landing}/nfip", "reference.jsonl", records)

events = {
    "1": [event("P100", 10, "INSERT", 101, 201, 500, "48201"),
          event("P200", 10, "INSERT", 101, 202, 300, "48201")],
    "2": [event("P300", 10, "INSERT", 102, 203, 475, "48201"),
          event("P100", 30, "UPDATE", 101, 201, 650, "48201"),
          event("P100", 20, "UPDATE", 101, 201, 550, "48201"),
          event("P200", 20, "DELETE"), event(" ", 10, "INSERT")],
}
name = f"00{batch}.jsonl"
if batch == "2" and not exists(f"{landing}/policies", "001.jsonl"):
    raise ValueError("Run batch 1 before batch 2")
if not exists(f"{landing}/policies", name):
    land(f"{landing}/policies", name, events[batch])
