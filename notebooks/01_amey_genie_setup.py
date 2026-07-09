# Databricks notebook source
# MAGIC %md
# MAGIC # Amey RailSuite — Genie Space Data Setup
# MAGIC
# MAGIC Creates four Gold tables in Unity Catalog with realistic UK rail operations data.
# MAGIC
# MAGIC | Table | Description |
# MAGIC |---|---|
# MAGIC | `gold_train_positions` | Current position, delay and status of every active train |
# MAGIC | `gold_route_kpis` | Hourly performance metrics per route — delay rate, P95, cancellations |
# MAGIC | `gold_h3_hotspots` | Geographic delay hotspots aggregated by H3 hex cell |
# MAGIC | `gold_match_quality` | TD/TRUST message fuzzy-match health — score, exact rate, updates |

# COMMAND ----------

# MAGIC %md
# MAGIC this is for demo

# COMMAND ----------

# DBTITLE 1,Configuration
dbutils.widgets.text("catalog", "serverless_stable_1acr1x_catalog")
dbutils.widgets.text("schema",  "amey_dev")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA  = dbutils.widgets.get("schema")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
print(f"Ready: {CATALOG}.{SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Table 1: Gold Train Positions

# COMMAND ----------

# DBTITLE 1,gold_train_positions
from pyspark.sql import Row
from datetime import datetime, timedelta
import random, math

random.seed(42)

# UK routes (name, start lat/lon, end lat/lon)
ROUTES = {
    "RT-01": ("London Euston → Birmingham",    51.528, -0.133, 52.477, -1.900),
    "RT-02": ("Manchester → Liverpool",        53.477, -2.243, 53.408, -2.991),
    "RT-03": ("London Paddington → Bristol",   51.516, -0.177, 51.449, -2.584),
    "RT-04": ("Edinburgh → Glasgow",           55.952, -3.189, 55.864, -4.257),
    "RT-05": ("London KGX → Leeds",            51.530, -0.123, 53.795, -1.548),
    "RT-06": ("Birmingham → Sheffield",        52.477, -1.900, 53.378, -1.463),
    "RT-07": ("London Waterloo → Southampton", 51.503, -0.114, 50.909, -1.404),
}

H3_CELLS = [f"8c2a3{i:03d}a{j}" for i in range(12) for j in range(8)]

now = datetime.now()
rows = []
train_id = 1000

for route_id, (route_name, lat1, lon1, lat2, lon2) in ROUTES.items():
    n_trains = random.randint(14, 22)
    for t in range(n_trains):
        frac = random.random()
        lat  = lat1 + (lat2 - lat1) * frac + random.gauss(0, 0.03)
        lon  = lon1 + (lon2 - lon1) * frac + random.gauss(0, 0.03)

        r = random.random()
        if r < 0.55:
            delay = max(0, int(random.gauss(20, 15)))
            status = "on_time"
        elif r < 0.80:
            delay = int(random.uniform(61, 290))
            status = "delayed"
        elif r < 0.93:
            delay = int(random.uniform(301, 900))
            status = "delayed"
        else:
            delay = int(random.uniform(50, 400))
            status = "cancelled"

        if delay <= 60:
            bucket = "On time"
        elif delay <= 300:
            bucket = "Minor delay"
        else:
            bucket = "Major delay"

        event_ts = now - timedelta(seconds=random.randint(10, 300))
        h3_idx   = abs(hash(f"{lat:.2f}{lon:.2f}")) % len(H3_CELLS)

        rows.append(Row(
            train_id          = f"T{train_id:04d}",
            route_id          = route_id,
            route_name        = route_name,
            event_ts          = event_ts.strftime("%Y-%m-%d %H:%M:%S"),
            lat               = round(lat, 5),
            lon               = round(lon, 5),
            delay_seconds     = delay,
            status            = status,
            delay_bucket      = bucket,
            h3_cell           = H3_CELLS[h3_idx],
            geom_wkt          = f"POINT({round(lon,5)} {round(lat,5)})",
            minutes_since_update = round(random.uniform(0.2, 5.0), 1),
        ))
        train_id += 1

df = spark.createDataFrame(rows)
df.write.mode("overwrite").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.`gold_train_positions`")
spark.sql(f"""
  ALTER TABLE `{CATALOG}`.`{SCHEMA}`.`gold_train_positions`
  SET TBLPROPERTIES ('comment' = 'Current position and delay status of every active train. delay_bucket: On time / Minor delay / Major delay. delay_seconds: 0=on-time, >300=major delay. status: on_time | delayed | cancelled.')
""")
count = spark.table(f"`{CATALOG}`.`{SCHEMA}`.`gold_train_positions`").count()
print(f"✓ gold_train_positions: {count} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Table 2: Gold Route KPIs

# COMMAND ----------

# DBTITLE 1,gold_route_kpis
random.seed(77)

rows = []
for route_id, (route_name, *_) in ROUTES.items():
    for h in range(24):
        hour_ts = (now.replace(minute=0, second=0, microsecond=0)
                   - timedelta(hours=23 - h)).strftime("%Y-%m-%d %H:%M:%S")
        r = random.Random(hash(f"{route_id}{h}") % (2**31))

        # Peak hours (7-9am, 4-7pm) have worse performance
        is_peak = h in (7, 8, 9, 16, 17, 18, 19)
        base_delay = r.uniform(25, 90) if is_peak else r.uniform(8, 45)
        p95        = base_delay * r.uniform(2.5, 5.0)
        total      = r.randint(180, 420)
        delayed    = int(total * r.uniform(0.12, 0.48 if is_peak else 0.28))
        cancelled  = int(total * r.uniform(0.0, 0.05))

        if p95 > 300:   band = "Critical"
        elif p95 > 120: band = "Poor"
        elif p95 > 30:  band = "Fair"
        else:           band = "Good"

        rows.append(Row(
            hour_ts          = hour_ts,
            route_id         = route_id,
            route_name       = route_name,
            total_msgs       = total,
            delayed_msgs     = delayed,
            cancelled_msgs   = cancelled,
            delay_rate       = round(delayed / total * 100, 1),
            cancel_rate      = round(cancelled / total * 100, 1),
            avg_delay        = round(base_delay, 0),
            p95_delay        = round(p95, 0),
            performance_band = band,
            is_peak_hour     = is_peak,
        ))

df = spark.createDataFrame(rows)
df.write.mode("overwrite").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.`gold_route_kpis`")
spark.sql(f"""
  ALTER TABLE `{CATALOG}`.`{SCHEMA}`.`gold_route_kpis`
  SET TBLPROPERTIES ('comment' = 'Hourly route performance KPIs. performance_band: Good/Fair/Poor/Critical based on p95_delay. delay_rate: % of messages delayed. p95_delay: 95th percentile delay in seconds.')
""")
count = spark.table(f"`{CATALOG}`.`{SCHEMA}`.`gold_route_kpis`").count()
print(f"✓ gold_route_kpis: {count} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Table 3: Gold H3 Hotspots

# COMMAND ----------

# DBTITLE 1,gold_h3_hotspots
random.seed(55)

rows = []
for cell in H3_CELLS:
    r = random.Random(hash(cell) % (2**31))
    total   = r.randint(40, 820)
    delayed = int(total * r.uniform(0.05, 0.65))
    avg_d   = r.uniform(15, 280)
    p95_d   = avg_d * r.uniform(2.2, 6.0)

    rows.append(Row(
        h3_cell      = cell,
        avg_delay    = round(avg_d, 1),
        p95_delay    = round(p95_d, 1),
        delay_rate   = round(delayed / total, 3),
        delayed_count= delayed,
        total_count  = total,
        period_start = (now - timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S"),
        period_end   = now.strftime("%Y-%m-%d %H:%M:%S"),
    ))

df = spark.createDataFrame(rows)
df.write.mode("overwrite").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.`gold_h3_hotspots`")
spark.sql(f"""
  ALTER TABLE `{CATALOG}`.`{SCHEMA}`.`gold_h3_hotspots`
  SET TBLPROPERTIES ('comment' = 'Geographic delay hotspots indexed by H3 hex cell. p95_delay: 95th percentile delay in seconds (>120=hotspot). delay_rate: fraction of events that were delayed. Use ORDER BY p95_delay DESC to find worst hotspots.')
""")
count = spark.table(f"`{CATALOG}`.`{SCHEMA}`.`gold_h3_hotspots`").count()
print(f"✓ gold_h3_hotspots: {count} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Table 4: Gold Match Quality

# COMMAND ----------

# DBTITLE 1,gold_match_quality
random.seed(99)

total_matches = 2400
exact_count   = int(total_matches * 0.71)
near_count    = int(total_matches * 0.22)
approx_count  = total_matches - exact_count - near_count

rows = []
for i in range(exact_count):
    r = random.Random(i * 7)
    rows.append(Row(
        join_key            = f"asset-{i:04d}",
        td_event_id         = f"TD-{i:06d}",
        trust_event_id      = f"TR-{i:06d}",
        match_type          = "EXACT",
        score_seconds       = 0.0,
        version             = r.randint(1, 2),
        last_updated        = (now - timedelta(seconds=r.randint(30, 3600))).strftime("%Y-%m-%d %H:%M:%S"),
        num_updates_24h     = r.randint(0, 1),
        exact_match_rate_pct= 71.0,
    ))

for i in range(near_count):
    r = random.Random((exact_count + i) * 13)
    rows.append(Row(
        join_key            = f"asset-N{i:04d}",
        td_event_id         = f"TD-N{i:06d}",
        trust_event_id      = f"TR-N{i:06d}",
        match_type          = "NEAREST",
        score_seconds       = round(r.uniform(1.0, 29.9), 1),
        version             = r.randint(1, 4),
        last_updated        = (now - timedelta(seconds=r.randint(30, 7200))).strftime("%Y-%m-%d %H:%M:%S"),
        num_updates_24h     = r.randint(1, 5),
        exact_match_rate_pct= 71.0,
    ))

for i in range(approx_count):
    r = random.Random((exact_count + near_count + i) * 17)
    rows.append(Row(
        join_key            = f"asset-A{i:04d}",
        td_event_id         = f"TD-A{i:06d}",
        trust_event_id      = f"TR-A{i:06d}",
        match_type          = "APPROXIMATE",
        score_seconds       = round(r.uniform(30.0, 89.9), 1),
        version             = r.randint(2, 8),
        last_updated        = (now - timedelta(seconds=r.randint(60, 14400))).strftime("%Y-%m-%d %H:%M:%S"),
        num_updates_24h     = r.randint(2, 12),
        exact_match_rate_pct= 71.0,
    ))

df = spark.createDataFrame(rows)
df.write.mode("overwrite").saveAsTable(f"`{CATALOG}`.`{SCHEMA}`.`gold_match_quality`")
spark.sql(f"""
  ALTER TABLE `{CATALOG}`.`{SCHEMA}`.`gold_match_quality`
  SET TBLPROPERTIES ('comment' = 'TD/TRUST message fuzzy-match health. match_type: EXACT (score=0, perfect), NEAREST (1-30s), APPROXIMATE (30-90s). exact_match_rate_pct: % of all matches that are EXACT — higher is better. num_updates_24h: how many times this match was revised in last 24h.')
""")
count = spark.table(f"`{CATALOG}`.`{SCHEMA}`.`gold_match_quality`").count()
print(f"✓ gold_match_quality: {count} rows")

# COMMAND ----------

# DBTITLE 1,Summary
for t in ["gold_train_positions", "gold_route_kpis", "gold_h3_hotspots", "gold_match_quality"]:
    count = spark.table(f"`{CATALOG}`.`{SCHEMA}`.`{t}`").count()
    print(f"  {t}: {count:,} rows")
print(f"\n✅ Setup complete — {CATALOG}.{SCHEMA}")