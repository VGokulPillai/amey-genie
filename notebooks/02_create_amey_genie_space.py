# Databricks notebook source
# MAGIC %md
# MAGIC # Create Amey RailSuite Genie Space

# COMMAND ----------

import json, requests

token   = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()
host    = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiUrl().get()
headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

dbutils.widgets.text("catalog",      "serverless_stable_1acr1x_catalog")
dbutils.widgets.text("schema",       "amey_dev")
dbutils.widgets.text("warehouse_id", "4484f27c707c5a31")

CATALOG      = dbutils.widgets.get("catalog")
SCHEMA       = dbutils.widgets.get("schema")
WAREHOUSE_ID = dbutils.widgets.get("warehouse_id")

tables = [
    f"{CATALOG}.{SCHEMA}.gold_train_positions",
    f"{CATALOG}.{SCHEMA}.gold_route_kpis",
    f"{CATALOG}.{SCHEMA}.gold_h3_hotspots",
    f"{CATALOG}.{SCHEMA}.gold_match_quality",
]

instructions = """You are helping Amey RailSuite operations teams understand real-time train performance across the UK rail network. Answer concisely with specific numbers.

== AVAILABLE TABLES ==

gold_train_positions: Current location and delay status of every active train.
  Columns: train_id, route_id, route_name, event_ts, lat, lon, delay_seconds,
  status (on_time|delayed|cancelled), delay_bucket (On time|Minor delay|Major delay),
  h3_cell, geom_wkt, minutes_since_update

gold_route_kpis: Hourly performance metrics per route — last 24 hours.
  Columns: hour_ts, route_id, route_name, total_msgs, delayed_msgs, cancelled_msgs,
  delay_rate (%), cancel_rate (%), avg_delay (s), p95_delay (s),
  performance_band (Good|Fair|Poor|Critical), is_peak_hour

gold_h3_hotspots: Geographic delay hotspots indexed by H3 hex cell.
  Columns: h3_cell, avg_delay (s), p95_delay (s), delay_rate (0-1 fraction),
  delayed_count, total_count, period_start, period_end

gold_match_quality: TD/TRUST message fuzzy-match health.
  Columns: join_key, td_event_id, trust_event_id, match_type (EXACT|NEAREST|APPROXIMATE),
  score_seconds (lower=better, 0=perfect), version, last_updated,
  num_updates_24h, exact_match_rate_pct

== KEY TERMS ==
On time = delay_seconds <= 60
Minor delay = 61-300 seconds
Major delay = delay_seconds > 300
Hotspot = h3_cell with p95_delay > 120 or delay_rate > 0.3
EXACT match = score_seconds = 0 (perfect TD/TRUST alignment)
Performance band: Good (p95<=30s), Fair (31-120s), Poor (121-300s), Critical (>300s)
Peak hours = is_peak_hour = true (07:00-09:00 and 16:00-19:00)

== ROUTES ==
RT-01: London Euston → Birmingham
RT-02: Manchester Piccadilly → Liverpool
RT-03: London Paddington → Bristol Temple Meads
RT-04: Edinburgh Waverley → Glasgow Central
RT-05: London Kings Cross → Leeds
RT-06: Birmingham New Street → Sheffield
RT-07: London Waterloo → Southampton Central

== FORMATTING ==
Delay times: seconds if < 120, minutes if >= 120 (e.g. "4 min 30 sec")
Rates: percentage with 1dp
Always sort delay results DESC (worst first) unless asked otherwise
Show top 10-20 results unless asked for more"""

# COMMAND ----------

# Remove any existing Amey Genie spaces
resp = requests.get(f"{host}/api/2.0/genie/spaces", headers=headers)
for sp in resp.json().get("spaces", []):
    if "Amey" in sp.get("title", ""):
        requests.post(f"{host}/api/2.0/genie/spaces/{sp['space_id']}/trash", headers=headers)
        print(f"Removed: {sp['space_id']} ({sp['title']})")

# Create the space
payload = {
    "title": "Amey RailSuite Ops Intelligence",
    "description": instructions,
    "warehouse_id": WAREHOUSE_ID,
    "serialized_space": json.dumps({"version": 2, "dataSources": {}})
}

resp = requests.post(f"{host}/api/2.0/genie/spaces", headers=headers, json=payload)
if resp.status_code not in (200, 201):
    raise Exception(f"Create failed: {resp.status_code} {resp.text}")

space   = resp.json()
SPACE_ID = space["space_id"]
print(f"Created: {SPACE_ID}")
print(f"URL: {host}/genie/rooms/{SPACE_ID}")

# COMMAND ----------

# Add tables
for table in tables:
    name = table.split(".")[-1]
    r = requests.post(
        f"{host}/api/2.0/genie/spaces/{SPACE_ID}/data-sources/tables",
        headers=headers,
        json={"table_name": table}
    )
    if r.status_code in (200, 201):
        print(f"  Added: {name}")
    else:
        r2 = requests.post(
            f"{host}/api/2.0/genie/spaces/{SPACE_ID}/data-sources",
            headers=headers,
            json={"table_name": table, "type": "TABLE"}
        )
        status = "Added (v2)" if r2.status_code in (200, 201) else f"Manual add needed ({r.status_code})"
        print(f"  {status}: {name}")

# COMMAND ----------

print(f"\n=== Amey RailSuite Genie Space Ready ===")
print(f"Space ID : {SPACE_ID}")
print(f"URL      : {host}/genie/rooms/{SPACE_ID}")
print(f"\nSample questions to try:")
questions = [
    "Show me the most delayed trains right now",
    "Which routes have the highest p95 delay in the last hour?",
    "Where are the delay hotspots?",
    "How many trains are currently delayed vs on time?",
    "What is the exact match rate for our message matching?",
    "Which routes are in Critical performance band?",
    "Show delay rate trend for RT-03",
    "What is the network-wide delay rate?",
    "Which region has the worst 5 hotspot cells?",
    "Did match quality improve today? Show updates by match type",
]
for q in questions:
    print(f"  · {q}")
