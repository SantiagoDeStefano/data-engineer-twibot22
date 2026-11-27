# CHAPTER 5. EXPERIMENTS AND RESULTS

> Draft. Numbers marked **[TODO]** must be filled from your own runs. Every other number below comes from
> files in the repository (`training/phase6_4branch_eval_*.csv`) or from the pipeline logs. Estimates are
> labelled "estimated" and kept separate from measured results, as the course guidelines require.

This chapter reports four experiments: (1) the classification quality of BotRGCN on the TwiBot-22
benchmark, (2) the execution time of each pipeline stage on the full dataset, (3) a single-machine
feasibility check that quantifies why distributed processing is needed, and (4) batch inference on the
crawled users.

## 5.1. Experiment 1: Classification Performance on TwiBot-22

### 5.1.1. Setup

- **Data:** the full TwiBot-22 user graph (1,000,000 users; 3,743,634 follower/following edges), with the
  official `split.csv` partition: 700,000 train / 200,000 validation / 100,000 test users (Table 2.1).
- **Model:** BotRGCN (Section 4.2) with RoBERTa description and tweet embeddings (768-d each),
  5 numerical and 3 categorical profile features, and 2 relation types. Hidden size d = 64
  (d/4 = 16 per input branch), dropout 0.3, AdamW (lr 1e-2, weight decay 5e-2),
  **[TODO: number of epochs used for these checkpoints]** epochs, full-batch training on an NVIDIA GPU
  **[TODO: GPU model]**.
- **Model selection:** the checkpoint with the best validation accuracy is kept and evaluated once on the test split.
- **Repetitions:** 5 independent runs with seeds 42–46. We report the mean ± standard deviation.
- **Threshold:** a user is classified as a bot if P(bot) ≥ 0.5. No class weighting is applied in the loss.
- **Metrics:** accuracy; macro-averaged precision, recall and F1; precision, recall and F1 of the bot
  class; ROC-AUC; PR-AUC (average precision). Computed with scikit-learn by `training/evaluate.py`.

### 5.1.2. Results

**Table 5.1: BotRGCN on the TwiBot-22 test split (100,000 users), mean ± std over 5 seeds**

| Metric | Mean | Std |
|---|---|---|
| Accuracy | 0.7792 | 0.0034 |
| Macro precision | 0.7382 | 0.0062 |
| Macro recall | 0.7012 | 0.0056 |
| **Macro F1** | **0.7138** | 0.0043 |
| Bot precision | 0.6624 | 0.0154 |
| Bot recall | 0.5116 | 0.0208 |
| **Bot F1** | **0.5769** | 0.0092 |
| ROC-AUC | 0.7960 | 0.0035 |
| PR-AUC | 0.6599 | 0.0057 |

**Table 5.2: Per-seed results**

| Seed | Accuracy | Macro F1 | Bot precision | Bot recall | Bot F1 | ROC-AUC | PR-AUC |
|---|---|---|---|---|---|---|---|
| 42 | 0.7810 | 0.7172 | 0.6635 | 0.5197 | 0.5828 | 0.7957 | 0.6634 |
| 43 | 0.7814 | 0.7122 | 0.6764 | 0.4942 | 0.5711 | 0.7933 | 0.6550 |
| 44 | 0.7802 | 0.7091 | 0.6767 | 0.4855 | 0.5653 | 0.7961 | 0.6548 |
| 45 | 0.7802 | 0.7193 | 0.6557 | 0.5340 | 0.5886 | 0.8018 | 0.6679 |
| 46 | 0.7732 | 0.7109 | 0.6400 | 0.5248 | 0.5767 | 0.7929 | 0.6581 |

**Figure 5.1:** ROC curves of the five runs (`training/phase6_4branch_roc_curve.png`).
**Figure 5.2:** Precision–recall curves of the five runs (`training/phase6_4branch_pr_curve.png`).

### 5.1.3. Analysis

- **Comparison with trivial baselines.** The test split contains 29.44% bots (Table 2.1). A classifier
  that always predicts "human" reaches 0.7056 accuracy but a bot F1 of 0 and a macro F1 of about 0.41.
  A random ranking gives ROC-AUC 0.5 and PR-AUC 0.294 (the bot rate). BotRGCN improves on these with a
  ROC-AUC of 0.796 and a PR-AUC of 0.660, more than twice the random PR-AUC.
- **Comparison with the published benchmark.** The TwiBot-22 paper (Feng et al., 2022) reports BotRGCN
  at about 79.7% accuracy and 57.5% F1 on TwiBot-22 **[TODO: verify these two values against the paper's
  table before citing them]**. Our reproduction (77.9% accuracy, 57.7% bot F1) is in the same range,
  which suggests that the pipeline (our Spark-based preprocessing and tensor export) reproduces the
  reference setting.
- **Stability.** The standard deviation across seeds is below 0.01 for every aggregate metric except bot
  recall (0.021). The result does not depend on a lucky seed.
- **Precision–recall trade-off.** Bot precision (0.66) is much higher than bot recall (0.51): at the 0.5
  threshold the model misses about half of the bots. Two factors explain this. The training split
  contains only 7.80% bots, against 29.44% in the test split (Section 2.2), and the loss is unweighted.
  Both push the model toward predicting "human". The PR curve shows that a lower threshold would raise
  recall at the cost of precision. Threshold tuning on the validation split, or a class-weighted loss,
  is a direct improvement (Section 6.3).
- **Label noise as an upper bound.** TwiBot-22 labels are about 90.5% accurate against expert annotation
  (Section 2.1), which limits the accuracy any model can show against these labels.

## 5.2. Experiment 2: Stage-Level Execution Time on the Full Dataset

### 5.2.1. Setup

- **Environment:** **[TODO: Kind on the local workstation, or GKE (3 × e2-standard-4)]**, MinIO object
  storage, Spark 3.5.3 on Kubernetes (cluster mode), **[TODO: executors × cores × memory]** per job,
  orchestrated by Airflow 3.0.6.
- **Input:** the full dataset (**[TODO: rows and GB per input, from `five_v.md`]**).
- **Measurement:** the duration of each Airflow task (start to end of the Spark application, including
  driver and executor pod start-up), read from the Airflow UI. **[TODO: number of runs; report the mean
  if repeated.]**

### 5.2.2. Results

**Table 5.3: Execution time per pipeline stage, full dataset**

| Stage | Input (rows / GB) | Output (rows / GB) | Time (s) | Throughput (rows/s) | Share of total |
|---|---|---|---|---|---|
| Bronze | [TODO] | [TODO] | [TODO] | [TODO] | [TODO] |
| Silver | [TODO] | [TODO] | [TODO] | [TODO] | [TODO] |
| Gold | [TODO] | [TODO] | [TODO] | [TODO] | [TODO] |
| to_pt | [TODO] | [TODO] | [TODO] | [TODO] | [TODO] |
| **Total** | | | **[TODO]** | | 100% |

**Figure 5.3:** Airflow Gantt view of one full run **[TODO: screenshot]**.

### 5.2.3. Analysis (fill in after the numbers)

Points to cover:

- **Dominant stage.** Which stage takes most of the time, and why. The usual causes in this pipeline:
  the tweet scans and the per-user aggregation in Gold (wide shuffles over tens of millions of rows), and
  the tensor export in to_pt, which collects the user feature table to the driver (`toPandas`) to build
  the `.pt` files. The driver collect is a single-node step and does not scale with more executors.
- **Fixed overhead.** Each Spark-on-Kubernetes job starts a driver pod and executor pods (about
  **[TODO]** s per job, visible as the gap before the first task). On small stages this overhead is a
  large share of the time.
- **Throughput.** Rows per second per stage. Using the measured throughput, estimate (and label as an
  estimate) the time for 10× more data, assuming linear scaling.
- **What would reduce it.** More executors for the shuffle-heavy stages, tuned
  `spark.sql.shuffle.partitions`, and replacing the driver-side collect in to_pt with a distributed write.

## 5.3. Experiment 3: Single-Machine Feasibility (Big Data Justification)

### 5.3.1. Setup

`scripts/five_v.py` runs on the local Kind cluster against the full `silver/twibot22` data. It
(a) measures the size, row count and full-scan time of every file with Spark, and (b) loads a sample of
200,000 tweets into pandas, measures their in-memory size, and extrapolates the RAM and time pandas would
need for the whole tweet table. The extrapolation is labelled as an estimate.

### 5.3.2. Results

**Table 5.4: pandas versus Spark on the tweet table** (paste from `five_v.md`)

| Metric | Value | Type |
|---|---|---|
| pandas sample: raw size → in-memory size | [TODO] MB → [TODO] MB ([TODO]×) | measured |
| pandas parse speed | [TODO] tweets/s | measured |
| RAM to load all tweets in pandas | ≈ [TODO] GB | estimated |
| Time to parse all tweets in pandas (1 core) | ≈ [TODO] h | estimated |
| RAM of the machine | [TODO] GB | measured |
| Spark full scan of all tweets | [TODO] s, processed partition by partition | measured |

### 5.3.3. Analysis

State the ratio of needed to available RAM from the table. If it is above 1, the tweet table cannot be
loaded into memory on one machine with a single-process tool, while Spark completes the same scan
because it streams the data partition by partition and can spill to disk. This is the quantitative
evidence for treating the problem as Big Data: the limit is reached by this workload on this hardware,
not by the raw file size alone.

## 5.4. Experiment 4: Batch Inference on Crawled Users

### 5.4.1. Setup

The registered model `botrgcn` (MLflow) scores the 553 crawled users after the stream → Bronze → Silver →
Gold → to_pt pipeline. Predictions are written to `gold-delta/predictions` and queried through Trino.
The crawled users have no ground-truth labels, so only the prediction distribution can be reported.

### 5.4.2. Results

**Table 5.5: Prediction distribution on crawled users**

| Run | Environment | Human | Bot | Model version |
|---|---|---|---|---|
| 1 | Kind (local) | 547 | 6 | [TODO] |
| 2 | GKE | 553 | 0 | [TODO] |

**[TODO: histogram of `bot_probability` from Trino, and the top 10 users by probability.]**

### 5.4.3. Analysis

- **Pipeline result.** The same pipeline runs end to end on both environments and produces predictions
  for every crawled user, which validates the integration of streaming ingestion, the Medallion layers,
  the tensor export and the model registry.
- **Few predicted bots.** Almost all crawled users are predicted human. Without labels this cannot be
  scored, but three causes are likely:
  1. *Domain shift:* the crawled users are a different population, collected years after TwiBot-22.
  2. *Feature normalisation:* in `spark/gold/to_pt.py` the numerical features are z-normalised with the
     mean and standard deviation of the 553 crawled users themselves, not with the TwiBot-22 training
     statistics, so the same raw value maps to a different input than during training.
  3. *Time-dependent features:* `active_days` is computed from the current date, so scores near the
     threshold move between runs. This explains the small difference between runs 1 and 2.
- These are reported as limitations (Section 6.2). Normalising with the training statistics is listed as
  future work (Section 6.3).
