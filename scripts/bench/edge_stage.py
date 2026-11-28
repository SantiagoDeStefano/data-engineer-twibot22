"""Benchmark stage: build the TwiBot-22 follow graph (the heaviest shuffle stage of the Gold edge step).

Reads edge.csv (6.6 GB, 170M rows) and user.jsonl, keeps followers/following edges whose two ends are
known users (two shuffle joins), de-duplicates, and writes Parquet. Prints BENCH_SECONDS=<job time>.
The job time is measured after all executors have registered, so pod start-up is excluded.
"""
import time

from pyspark.sql import functions as F

from modules.session import create_spark

SILVER = "s3a://silver/twibot22"
OUT = "s3a://gold/_bench/follow_edges"

spark = create_spark("bench-edge-stage")
t0 = time.time()
users = spark.read.text(f"{SILVER}/user.jsonl").select(F.get_json_object("value", "$.id").alias("id"))
edges = (spark.read.csv(f"{SILVER}/edge.csv", header=True)
         .where(F.col("relation").isin("followers", "following")))
follow = (edges
          .join(users.withColumnRenamed("id", "source_id"), "source_id", "left_semi")
          .join(users.withColumnRenamed("id", "target_id"), "target_id", "left_semi")
          .dropDuplicates(["source_id", "target_id", "relation"]))
follow.write.mode("overwrite").parquet(OUT)
elapsed = time.time() - t0
print(f"rows={spark.read.parquet(OUT).count()}")
print(f"BENCH_SECONDS={elapsed:.1f}")
spark.stop()
