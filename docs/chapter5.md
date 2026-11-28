# CHAPTER 5. EXPERIMENTS AND RESULTS

## 5.1. Setup

We measure how Spark resource settings affect the run time of one heavy pipeline stage: building the
TwiBot-22 follow graph. The stage reads `edge.csv` (6.64 GB, 170,185,937 rows) and `user.jsonl`
(1,000,000 users), keeps the `followers`/`following` edges whose two ends are known users (two shuffle
joins), removes duplicates and writes the 3,743,634 resulting edges to Parquet
(`scripts/bench/edge_stage.py`).

- **Environment:** [TODO: GKE, 3 × e2-standard-4 (12 vCPU, 48 GB) / Kind], Spark 3.5.3 on Kubernetes,
  data in MinIO.
- **Baseline:** 2 executors × 2 cores × 4 GB, 200 shuffle partitions.
- **Method:** one factor at a time. Each run changes a single parameter from the baseline
  (`scripts/bench/resource_scaling.sh`). Adaptive query execution and broadcast joins are disabled, so
  the shuffle-partition setting is applied as given and both joins always shuffle.
- **Metric:** job time in seconds, measured after all executors have registered, so pod start-up is
  excluded. Each configuration was run once.

## 5.2. Results

**Table 5.1: Run time of the follow-graph stage per configuration (one run each)**

| Parameter changed | Configuration | Total cores | Time (s) | Speed-up vs. baseline |
|---|---|---|---|---|
| — (baseline) | 2 exec × 2 cores × 4 GB, 200 partitions | 4 | 160.2 | 1.00× |
| Executors | 1 executor | 2 | 220.9 | 0.73× |
| | 4 executors | 8 | 145.2 | 1.10× |
| Cores per executor | 1 core | 2 | 233.2 | 0.69× |
| | 3 cores | 6 | 150.0 | 1.07× |
| Executor memory | 2 GB | 4 | 153.0 | 1.05× |
| | 8 GB | 4 | 227.0 | 0.71× |
| Shuffle partitions | 50 | 4 | **123.8** | **1.29×** |
| | 800 | 4 | 252.2 | 0.64× |

## 5.3. Analysis

- **Parallelism helps up to about 4 cores, then levels off.** Going from 2 to 4 total cores cuts the
  time by 27–31% (220.9 s / 233.2 s → 160.2 s), whether the extra cores come from more executors or
  more cores per executor. Doubling again to 8 cores saves only 9% (145.2 s), and 6 cores only 6%.
  Beyond 4 cores the stage is limited by reading the 6.6 GB CSV from a single MinIO instance (I/O), not
  by CPU, so adding compute brings little.
- **Shuffle partitions have the largest effect.** The stage outputs only 3.7M rows, so the default 200
  partitions creates many small tasks and files whose scheduling overhead dominates. 50 partitions is
  the fastest configuration overall (123.8 s, 1.29× faster), and 800 partitions doubles the time
  (252.2 s). With 4 cores, 50 partitions is about 12 tasks per core, enough to balance the load without
  the per-task overhead.
- **Memory is not a bottleneck.** 2 GB per executor is as fast as 4 GB (153.0 s against 160.2 s), so
  the shuffle fits in memory without spilling. The slower 8 GB run (227.0 s) is not explained by
  memory, since more memory cannot add work. It is most likely run-to-run variance from a single
  measurement, for example the executors being scheduled on a busier node. [TODO: repeat the
  memory=8g run (REPEAT=3) and report the mean before drawing conclusions from it.]
- **Most cost-effective setting:** 2 executors × 2 cores × 2 GB with 50 shuffle partitions. It uses
  half the memory of the baseline and is the fastest region of the table, while doubling the cores to
  8 buys only 9%. Right-sizing the partition count gave a larger gain than any increase in hardware. (The two
  improvements were measured separately; their combination was not run.)
- **Limitation:** one run per configuration, so differences below about 10% (4 vs. 6 vs. 8 cores,
  2 GB vs. 4 GB) are within measurement noise.
