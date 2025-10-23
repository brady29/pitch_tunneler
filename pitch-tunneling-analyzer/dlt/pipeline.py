import dlt
from pyspark.sql import functions as F

DB = spark.conf.get("pip.db", "baseball.tunneling")
RAW_STATCAST = spark.conf.get("pip.raw_statcast", "/Volumes/baseball/tunneling/raw/statcast")

# ---------- BRONZE ----------
@dlt.table(name=f"{DB}.bronze_statcast_pitch", comment="Raw statcast pitch events")
def bronze_statcast_pitch():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .load(RAW_STATCAST)
    )

# ---------- SILVER ----------
@dlt.view(name=f"{DB}.silver_pitch_view")
def silver_pitch_view():
    df = dlt.read_stream(f"{DB}.bronze_statcast_pitch")
    # Minimal projection + typing (expand as needed)
    cols = [
        "game_date","game_pk","at_bat_number","pitch_number",
        "pitcher","batter","pitch_type","release_speed",
        "release_pos_x","release_pos_y","release_pos_z",
        "vx0","vy0","vz0","pfx_x","pfx_z","plate_x","plate_z",
        "description","events","stand","p_throws","home_team","away_team"
    ]
    dfp = df.select(*[c for c in cols if c in df.columns])
    return (
        dfp
        .withColumn("game_date", F.to_date("game_date"))
        .withColumn("release_speed", F.col("release_speed").cast("double"))
        .withColumn("release_pos_x", F.col("release_pos_x").cast("double"))
        .withColumn("release_pos_y", F.col("release_pos_y").cast("double"))
        .withColumn("release_pos_z", F.col("release_pos_z").cast("double"))
        .withColumn("vx0", F.col("vx0").cast("double"))
        .withColumn("vy0", F.col("vy0").cast("double"))
        .withColumn("vz0", F.col("vz0").cast("double"))
        .withColumn("pfx_x", F.col("pfx_x").cast("double"))
        .withColumn("pfx_z", F.col("pfx_z").cast("double"))
        .withColumn("plate_x", F.col("plate_x").cast("double"))
        .withColumn("plate_z", F.col("plate_z").cast("double"))
    )

@dlt.table(name=f"{DB}.silver_pitch", comment="Cleaned per-pitch table with basic types")
@dlt.expect_or_drop("valid_release", "release_speed > 40 AND release_speed < 110")
@dlt.expect("release_zone_ok", "release_pos_z BETWEEN 3.0 AND 8.0")
def silver_pitch():
    return (
        dlt.read_stream(f"{DB}.silver_pitch_view")
        .dropDuplicates(["game_pk","at_bat_number","pitch_number","pitcher"])
    )

@dlt.table(name=f"{DB}.silver_pairs", comment="Consecutive pitch pairs with lag features")
def silver_pairs():
    from pyspark.sql.window import Window
    win = Window.partitionBy("pitcher","game_pk","at_bat_number").orderBy("pitch_number")
    df = dlt.read_stream(f"{DB}.silver_pitch")
    return (
        df
        .withColumn("prev_pitch_type", F.lag("pitch_type").over(win))
        .withColumn("prev_release_pos_x", F.lag("release_pos_x").over(win))
        .withColumn("prev_release_pos_y", F.lag("release_pos_y").over(win))
        .withColumn("prev_release_pos_z", F.lag("release_pos_z").over(win))
        .withColumn("prev_vx0", F.lag("vx0").over(win))
        .withColumn("prev_vy0", F.lag("vy0").over(win))
        .withColumn("prev_vz0", F.lag("vz0").over(win))
        .withColumn("prev_plate_x", F.lag("plate_x").over(win))
        .withColumn("prev_plate_z", F.lag("plate_z").over(win))
        .filter(F.col("prev_pitch_type").isNotNull())
    )
