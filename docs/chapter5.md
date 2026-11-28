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
  excluded. [TODO: number of repetitions; report the mean.]

## 5.2. Results

**Table 5.1: Run time of the follow-graph stage per configuration**

| Parameter changed | Configuration | Time (s) | vs. baseline |
|---|---|---|---|
| — (baseline) | 2 exec × 2 cores × 4 GB, 200 partitions | [TODO] | 1.00× |
| Executors | 1 executor | [TODO] | [TODO] |
| | 4 executors | [TODO] | [TODO] |
| Cores per executor | 1 core | [TODO] | [TODO] |
| | 3 cores | [TODO] | [TODO] |
| Executor memory | 2 GB | [TODO] | [TODO] |
| | 8 GB | [TODO] | [TODO] |
| Shuffle partitions | 50 | [TODO] | [TODO] |
| | 800 | [TODO] | [TODO] |

## 5.3. Analysis

[TODO: fill in from the table. Cover these points.]

- **Parallelism (executors × cores):** does doubling the total cores roughly halve the time, or does it
  level off? Where it levels off, the limit is reading from MinIO (I/O), not CPU.
- **Memory:** too little memory makes Spark spill shuffle data to disk and slows the job; beyond the
  amount the shuffle needs, more memory brings no further gain.
- **Shuffle partitions:** too few gives large tasks that spill and leave cores idle; too many adds
  scheduling and small-file overhead. Report the best setting.
- **Conclusion:** state the most cost-effective configuration (the fewest resources within about 10% of
  the fastest run). It links directly to the cost analysis in B2.
