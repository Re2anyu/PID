"""Spark batch: agregasi terdistribusi clean_reading -> report_avg_temp_spark (pembanding hasil SQL/Python, dan uji performa)."""
import os
import time

from pyspark.sql import SparkSession, functions as F

JDBC = f"jdbc:postgresql://{os.getenv('DB_HOST','postgres')}:5432/{os.getenv('DB_NAME','monitoring')}"
PROPS = {"user": os.getenv("ETL_DB_USER", "etl_writer"), "password": os.environ["ETL_DB_PASSWORD"], "driver": "org.postgresql.Driver"}

spark = SparkSession.builder.appName("temperature-batch").getOrCreate()
t0 = time.time()
df = spark.read.jdbc(JDBC, "clean_reading", properties=PROPS)
out = (df.groupBy("room_id").agg(F.count("*").alias("n_events"), F.round(F.avg("temperature_c"), 2).alias("avg_temp_c"),
                                 F.min("temperature_c").alias("min_temp_c"), F.max("temperature_c").alias("max_temp_c"))
       .withColumn("generated_at", F.current_timestamp()))
out.cache()
n = out.count()
# hapus lalu isi ulang (etl_writer punya DELETE pada tabel ini). psycopg2 diinstal di image Spark (lihat Dockerfile.spark)
import psycopg2
with psycopg2.connect(host=os.getenv("DB_HOST", "postgres"), dbname=os.getenv("DB_NAME", "monitoring"), user=PROPS["user"], password=PROPS["password"]) as c, c.cursor() as cur:
    cur.execute("DELETE FROM report_avg_temp_spark")
out.write.jdbc(JDBC, "report_avg_temp_spark", mode="append", properties=PROPS)
print(f"spark_batch rooms={n} elapsed_s={time.time()-t0:.2f}")
