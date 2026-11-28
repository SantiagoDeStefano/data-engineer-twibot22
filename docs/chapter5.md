# CHAPTER 5. EXPERIMENTS AND RESULTS

This chapter evaluates the processing side of the pipeline: how Spark resource settings affect a heavy
stage (5.1), and how the Spark implementation compares with the original single-process preprocessing
(5.2). Model quality is reported in Section 4.x [TODO: section where the BotRGCN metrics are].

## 5.1. Experiment 1: Resource Configuration

### 5.1.1. Setup

We measure the run time of one heavy pipeline stage, building the TwiBot-22 follow graph, while changing
Spark resources. The stage reads `edge.csv` (6.64 GB, 170,185,937 rows) and `user.jsonl` (1,000,000
users), keeps the `followers`/`following` edges whose two ends are known users (two shuffle joins),
removes duplicates and writes the 3,743,634 resulting edges to Parquet.

- **Environment:** [TODO: GKE, 3 × e2-standard-4 (12 vCPU, 48 GB) / Kind], Spark 3.5.3 on Kubernetes,
  data in MinIO.
- **Baseline:** 2 executors × 2 cores × 4 GB, 200 shuffle partitions.
- **Method:** one factor at a time. Each run changes a single parameter from the baseline. Adaptive query
  execution and broadcast joins are disabled, so the shuffle-partition setting is applied as given and
  both joins always shuffle.
- **Metric:** job time in seconds, measured after all executors have registered (pod start-up excluded).
  Each configuration was run once.

### 5.1.2. Results

**Table 5.1: Run time of the follow-graph stage per configuration**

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

### 5.1.3. Analysis

- **Parallelism helps up to about 4 cores, then levels off.** Going from 2 to 4 total cores cuts the
  time by 27–31%, whether the cores come from more executors or more cores per executor. 6 and 8 cores
  save only a further 6–9%. Beyond 4 cores the stage is limited by reading the CSV from a single MinIO
  instance (I/O), not by CPU.
- **Shuffle partitions have the largest effect.** The output is only 3.7M rows, so 200 partitions create
  many small tasks and files whose overhead dominates. 50 partitions is the fastest run (123.8 s, 1.29×),
  and 800 partitions takes almost twice as long as 50.
- **Memory is not a bottleneck.** 2 GB per executor is as fast as 4 GB, so the shuffle fits in memory.
  The slower 8 GB run (227.0 s) cannot be caused by the extra memory itself. It is most likely
  run-to-run variance in a single measurement, such as executor placement on a busier node.
- **Most cost-effective setting:** 2 executors × 2 cores × 2 GB with 50 partitions. Tuning the partition
  count gave a larger gain than adding hardware. The two improvements were measured separately; their
  combination was not run.
- **Limitation:** one run per configuration, so differences below about 10% are within measurement noise.

## 5.2. Experiment 2: Spark versus the Original Single-Process Preprocessing

### 5.2.1. Setup

The original BotRGCN preprocessing script (`preprocess_1.py`: labels, splits, edges, numerical and
categorical features) runs as single-process Python. `twibot22_to_pt.py` reimplements the same steps in
Spark and runs as an Airflow task. Both produce the same tensors from the full dataset. Text embedding
(`preprocess_2.py` / `embed.py`) is excluded from both, since it runs separately on a GPU.

### 5.2.2. Results

**Table 5.2: Run time of the tensor-export stage, full dataset**

| Implementation | Hardware | Time |
|---|---|---|
| `preprocess_1.py` (single-process Python) | [TODO: machine] | ≈ [TODO] h |
| `twibot22_to_pt.py` (Spark) | [TODO: cluster], 2 executors × 4 GB, 4 GB driver | 47 min 30 s |

### 5.2.3. Analysis

The Spark implementation is about [TODO]× faster. It splits the input into partitions processed in
parallel, reads the JSON files line by line instead of loading them whole, and replaces Python loops over
users and edges with distributed joins. [If the two runs used different hardware, state that part of the
speed-up comes from the hardware.]
