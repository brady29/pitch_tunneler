# Databricks notebook source
# MAGIC %run ./00_config
from pyspark.sql import functions as F
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")

pairs = spark.table(f"{DB}.silver_pairs")

gold = (
    pairs
    .withColumn("ts_placeholder", F.lit(0.0))  # real TS will come later
)

gold.write.mode("overwrite").saveAsTable(f"{DB}.gold_tunnel_features")
display(gold.limit(10))
