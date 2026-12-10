"""Spark Structured Streaming: Kafka -> validasi -> dedup (event_id) -> rata-rata per ruang per jendela 1 menit -> PostgreSQL.

Dua query dari satu sumber:
  A) stateless : baris tidak valid -> stream_quarantine
  B) stateful  : baris valid -> join metadata -> dropDuplicatesWithinWatermark(event_id) -> window(1 menit) -> stream_window_avg
Aturan validasi identik dengan src/pipeline/core.py (rentang 0..60, timestamp berzona, tidak >5 menit di masa depan, perangkat aktif).
Batasan: dropDuplicatesWithinWatermark menyimpan kejadian pertama dan membuang sisanya diam-diam, sehingga DUPLICATE vs ID_CONFLICT
tidak dicatat di jalur stream (dicatat di jalur batch).
"""
import os
from datetime import timezone
import psycopg2

from pyspark.sql import SparkSession, functions as F, types as T

BOOT = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
DB_HOST = os.getenv("DB_HOST", "postgres")
DB_NAME = os.getenv("DB_NAME", "monitoring")
DB_USER = os.getenv("ETL_DB_USER", "etl_writer")
DB_PASS = os.environ["ETL_DB_PASSWORD"]

JDBC = f"jdbc:postgresql://{DB_HOST}:5432/{DB_NAME}"
PROPS = {"user": DB_USER, "password": DB_PASS, "driver": "org.postgresql.Driver"}
CKPT = os.getenv("CHECKPOINT_DIR", "/tmp/checkpoints")

spark = SparkSession.builder.appName("temperature-stream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")

devices = spark.read.jdbc(JDBC, "device", properties=PROPS).select("device_id", "room_id", "status")  # metadata statis (broadcast join)

raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOT).option("subscribe", "temperature.raw")
       .option("startingOffsets", "latest").load().select(F.col("value").cast("string").alias("payload")))

# semua field dibaca sebagai string agar nilai tidak valid tidak membuat parsing gagal
schema = T.StructType([T.StructField(n, T.StringType()) for n in ("event_id", "device_id", "recorded_at", "temperature_c")])
p = raw.withColumn("j", F.from_json("payload", schema)).select("payload", "j.*")
p = (p.withColumn("ts", F.to_timestamp(F.when(F.col("recorded_at").rlike(r"(Z|[+-]\d{2}:?\d{2})$"), F.col("recorded_at"))))  # tanpa zona -> null
       .withColumn("temp", F.col("temperature_c").cast("double")))
p = p.join(F.broadcast(devices), "device_id", "left")

blank = lambda c: F.col(c).isNull() | (F.trim(F.col(c)) == "")
reason = (F.when(blank("event_id") | blank("device_id") | blank("recorded_at") | blank("temperature_c"), "MISSING_FIELD")
          .when(F.col("ts").isNull() | (F.col("ts") > F.current_timestamp() + F.expr("INTERVAL 5 MINUTES")), "BAD_TIMESTAMP")
          .when(F.col("temp").isNull() | F.isnan("temp") | (F.col("temp") < 0) | (F.col("temp") > 60), "INVALID_TEMP")
          .when(F.col("room_id").isNull(), "UNKNOWN_DEVICE")
          .when(F.col("status") != "active", "INACTIVE_DEVICE"))
p = p.withColumn("reject_reason", reason)


def write_jdbc(table):
    def _w(df, _id):
        df.write.jdbc(JDBC, table, mode="append", properties=PROPS)
    return _w


def upsert_window_avg(df, _id):
    rows = df.collect()
    if not rows:
        return

    def to_utc(dt):
        return dt.replace(tzinfo=timezone.utc) if dt and dt.tzinfo is None else dt

    data = [
        (to_utc(r["window_start"]), to_utc(r["window_end"]), r["room_id"], r["n_events"], r["avg_temp_c"])
        for r in rows
    ]
    sql = """
        INSERT INTO stream_window_avg (window_start, window_end, room_id, n_events, avg_temp_c)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (window_start, room_id) DO UPDATE SET
            window_end = EXCLUDED.window_end,
            n_events   = EXCLUDED.n_events,
            avg_temp_c = EXCLUDED.avg_temp_c
    """
    with psycopg2.connect(host=DB_HOST, dbname=DB_NAME, user=DB_USER, password=DB_PASS) as conn:
        with conn.cursor() as cur:
            cur.executemany(sql, data)


bad = p.where("reject_reason IS NOT NULL").select("payload", "reject_reason")
q_bad = (bad.writeStream.foreachBatch(write_jdbc("stream_quarantine")).option("checkpointLocation", f"{CKPT}/bad").start())

good = (p.where("reject_reason IS NULL")
        .select("event_id", "room_id", F.col("ts").alias("ts"), F.col("temp").alias("temp"))
        .withWatermark("ts", "2 minutes")
        .dropDuplicatesWithinWatermark(["event_id"]))
agg = (good.groupBy(F.window("ts", "1 minute"), "room_id")
       .agg(F.count("*").alias("n_events"), F.round(F.avg("temp"), 2).alias("avg_temp_c"))
       .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"), "room_id", "n_events", "avg_temp_c"))
q_good = (agg.writeStream.outputMode("append")
          .foreachBatch(upsert_window_avg).option("checkpointLocation", f"{CKPT}/good").start())

spark.streams.awaitAnyTermination()