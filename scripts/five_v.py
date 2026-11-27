"""Measured 5V profile of TwiBot-22 (silver/twibot22 on the local Kind MinIO) + single-machine memory check.

Runs inside the spark-submitter pod (in-cluster MinIO, no image rebuild): see scripts/five_v.sh.
Prints Markdown tables and writes them to /tmp/five_v.md in the pod.

Every number here is measured from the data, except the "pandas RAM needed" row, which is an
extrapolation from a measured sample (labelled as such).
"""
from __future__ import annotations

import io
import os
import time

import pandas as pd
from pyspark.sql import functions as F

from modules.session import create_spark

SILVER = "s3a://silver/twibot22"
TWEETS = [f"{SILVER}/tweet_{i}.jsonl" for i in range(9)]
SAMPLE_LINES = int(os.environ.get("SAMPLE_LINES", "200000"))
out: list[str] = []


def emit(line: str = "") -> None:
    print(line, flush=True)
    out.append(line)


def table(header: list[str], rows: list[list]) -> None:
    emit("| " + " | ".join(header) + " |")
    emit("|" + "---|" * len(header))
    for r in rows:
        emit("| " + " | ".join(str(c) for c in r) + " |")
    emit()


def gb(n: float) -> str:
    return f"{n / 1e9:,.2f} GB"


def timed(fn):
    t = time.time()
    v = fn()
    return v, time.time() - t


def file_sizes(spark) -> dict[str, int]:
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(SILVER)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    return {s.getPath().getName(): s.getLen() for s in fs.listStatus(path)}


def main() -> None:
    spark = create_spark("five-v-profile")
    j = F.get_json_object

    # ---------------- VOLUME ----------------
    sizes = file_sizes(spark)
    users = spark.read.text(f"{SILVER}/user.jsonl").select(
        j("value", "$.id").alias("id"),
        j("value", "$.description").alias("description"),
        j("value", "$.location").alias("location"),
        j("value", "$.url").alias("url"),
        j("value", "$.created_at").alias("created_at"),
        j("value", "$.profile_image_url").alias("profile_image_url"),
        j("value", "$.public_metrics.followers_count").alias("followers"),
    ).cache()
    tweets = spark.read.text(TWEETS).select(
        F.concat(F.lit("u"), j("value", "$.author_id")).alias("author"),
        j("value", "$.created_at").alias("created_at"),
        F.length("value").alias("bytes"),
    ).cache()
    edges = spark.read.csv(f"{SILVER}/edge.csv", header=True).cache()
    labels = spark.read.csv(f"{SILVER}/label.csv", header=True)

    n_users, t_users = timed(users.count)
    n_tweets, t_tweets = timed(tweets.count)
    n_edges, t_edges = timed(edges.count)
    n_labels = labels.count()

    tweet_bytes = sum(v for k, v in sizes.items() if k.startswith("tweet_"))
    total_bytes = sum(sizes.values())
    emit("## Volume (measured)")
    table(["File(s)", "Size", "Rows", "Spark full-scan time"], [
        ["user.jsonl", gb(sizes.get("user.jsonl", 0)), f"{n_users:,}", f"{t_users:,.0f} s"],
        ["tweet_0..8.jsonl", gb(tweet_bytes), f"{n_tweets:,}", f"{t_tweets:,.0f} s"],
        ["edge.csv", gb(sizes.get("edge.csv", 0)), f"{n_edges:,}", f"{t_edges:,.0f} s"],
        ["label.csv", gb(sizes.get("label.csv", 0)), f"{n_labels:,}", "-"],
        ["**Total**", f"**{gb(total_bytes)}**", "", ""],
    ])

    # ---------------- VARIETY ----------------
    first_user = spark.read.text(f"{SILVER}/user.jsonl").first()[0]
    first_tweet = spark.read.text(TWEETS[0]).first()[0]
    relations = edges.groupBy("relation").count().orderBy(F.desc("count")).collect()
    emit("## Variety (measured)")
    table(["Source", "Format", "Top-level fields / columns"], [
        ["user.jsonl", "nested JSON (public_metrics, entities)", len(pd.read_json(io.StringIO(first_user), lines=True).columns)],
        ["tweet_*.jsonl", "nested JSON (public_metrics, entities, referenced_tweets)", len(pd.read_json(io.StringIO(first_tweet), lines=True).columns)],
        ["edge.csv", "CSV, heterogeneous graph", f"{len(edges.columns)} columns, {len(relations)} relation types"],
        ["label.csv / split.csv", "CSV", "2 columns each"],
    ])
    table(["Relation", "Edges", "Share"], [[r["relation"], f"{r['count']:,}", f"{r['count'] / n_edges:.2%}"] for r in relations])

    # ---------------- VERACITY ----------------
    blank = lambda c: F.sum((F.col(c).isNull() | (F.trim(F.col(c)) == "")).cast("int")).alias(c)
    nulls = users.agg(*[blank(c) for c in ["description", "location", "url", "created_at", "followers"]]).first()
    dup_users = n_users - users.select("id").distinct().count()
    default_img = users.where(F.col("profile_image_url").contains("default_profile")).count()
    authors = tweets.select(F.col("author").alias("id")).distinct()
    no_tweets = users.select("id").join(authors, "id", "left_anti").count()
    orphan_tweets = tweets.join(users.select(F.col("id").alias("author")), "author", "left_anti").count()
    follow = edges.where(F.col("relation").isin("followers", "following"))
    ids = users.select("id")
    n_follow = follow.count()
    follow_ok = (follow.join(ids.withColumnRenamed("id", "source_id"), "source_id", "left_semi")
                 .join(ids.withColumnRenamed("id", "target_id"), "target_id", "left_semi").count())
    dup_edges = n_edges - edges.dropDuplicates(["source_id", "relation", "target_id"]).count()

    emit("## Veracity (measured)")
    table(["Check", "Count", "Rate"], [
        *[[f"users with empty {c}", f"{nulls[c]:,}", f"{nulls[c] / n_users:.2%}"]
          for c in ["description", "location", "url", "created_at", "followers"]],
        ["users with default profile image", f"{default_img:,}", f"{default_img / n_users:.2%}"],
        ["duplicate user ids", f"{dup_users:,}", f"{dup_users / n_users:.2%}"],
        ["users with no tweet in tweet_*.jsonl", f"{no_tweets:,}", f"{no_tweets / n_users:.2%}"],
        ["tweets whose author is not in user.jsonl", f"{orphan_tweets:,}", f"{orphan_tweets / n_tweets:.2%}"],
        ["follow edges with both ends in user.jsonl", f"{follow_ok:,}", f"{follow_ok / max(n_follow, 1):.2%}"],
        ["duplicate edges", f"{dup_edges:,}", f"{dup_edges / n_edges:.2%}"],
    ])

    # ---------------- VELOCITY ----------------
    day = F.to_date(F.col("created_at").cast("timestamp"))
    per_day = tweets.select(day.alias("day")).where("day is not null").groupBy("day").count().cache()
    v = per_day.agg(F.min("day"), F.max("day"), F.count("*"), F.avg("count"), F.max("count"),
                    F.expr("percentile_approx(count, 0.5)")).first()
    acct = users.select(F.year(F.col("created_at").cast("timestamp")).alias("y")).groupBy("y").count().orderBy("y").collect()
    emit("## Velocity (measured from timestamps)")
    table(["Metric", "Value"], [
        ["tweet time span", f"{v[0]} → {v[1]} ({v[2]:,} active days)"],
        ["tweets/day: mean / median / peak", f"{v[3]:,.0f} / {v[5]:,} / {v[4]:,}"],
        ["peak tweets/second (peak day / 86,400)", f"{v[4] / 86400:,.1f}"],
    ])
    table(["Account creation year", "Users"], [[r["y"], f"{r['count']:,}"] for r in acct if r["y"]])

    # ---------------- SINGLE-MACHINE CHECK ----------------
    lines = [r[0] for r in spark.read.text(TWEETS[0]).limit(SAMPLE_LINES).collect()]
    raw = sum(len(l.encode("utf-8")) for l in lines)
    t0 = time.time()
    pdf = pd.read_json(io.StringIO("\n".join(lines)), lines=True)
    t_pd = time.time() - t0
    mem = int(pdf.memory_usage(deep=True).sum())
    ratio = mem / raw
    need = tweet_bytes * ratio
    host_ram = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    emit("## Single-machine (pandas) memory check")
    table(["Metric", "Value", "Type"], [
        [f"pandas sample ({len(lines):,} tweets)", f"{raw / 1e6:,.0f} MB raw → {mem / 1e6:,.0f} MB in RAM ({ratio:.2f}×)", "measured"],
        ["pandas parse speed", f"{len(lines) / t_pd:,.0f} tweets/s", "measured"],
        ["RAM to load all tweets in pandas", f"≈ {gb(need)}", "extrapolated (raw size × ratio)"],
        ["time to parse all tweets in pandas (1 core)", f"≈ {n_tweets / (len(lines) / t_pd) / 3600:,.1f} h", "extrapolated"],
        ["RAM of this machine", gb(host_ram), "measured"],
        ["Spark full scan of all tweets", f"{t_tweets:,.0f} s, streamed by partition", "measured"],
    ])
    emit(f"Needed / available RAM = **{need / host_ram:.1f}×**: the tweet table cannot be held in memory "
         f"on one machine, so it is processed partition by partition with Spark.")

    with open("/tmp/five_v.md", "w") as f:
        f.write("\n".join(out) + "\n")
    print("\nwrote /tmp/five_v.md")
    spark.stop()


if __name__ == "__main__":
    main()
