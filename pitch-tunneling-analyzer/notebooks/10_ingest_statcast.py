# Databricks notebook source
# MAGIC %run ./00_config

from pybaseball import statcast
import pandas as pd
import os

# Widgets for dates
if "start_dt" not in dbutils.widgets.getArgumentNames():
    dbutils.widgets.text("start_dt", DEFAULT_START)
if "end_dt" not in dbutils.widgets.getArgumentNames():
    dbutils.widgets.text("end_dt", DEFAULT_END)

start_dt = dbutils.widgets.get("start_dt")
end_dt   = dbutils.widgets.get("end_dt")

# Ensure DB
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
import 00_config as cfg  # noqa
cfg.ensure_db(spark)

# Land a small batch of Statcast to RAW as JSONL
out_dir = f"{RAW_STATCAST}/{start_dt}_to_{end_dt}".replace("-", "/")
os.makedirs(out_dir, exist_ok=True)

print(f"Fetching Statcast {start_dt}..{end_dt}")
df = statcast(start_dt=start_dt, end_dt=end_dt)  # pandas DataFrame
out_path = f"{out_dir}/part-00000.json"
df.to_json(out_path, orient="records", lines=True)
print(f"Wrote {len(df):,} rows → {out_path}")
