# TwiBot-22 Data Engineering Pipeline

A Kubernetes-based data pipeline that turns raw Twitter/X data into model-ready datasets for graph-based
bot detection. It has two flows that share one storage layer and one model registry:

- **TwiBot-22 benchmark flow (batch).** The public [TwiBot-22](https://github.com/LuoUndergradXJTU/TwiBot-22)
  dataset (109 GB: 1M users, 88.2M tweets, 170.2M edges) is converted with Spark into Delta tables and
  then into PyTorch tensors for training a BotRGCN classifier.
- **Crawled-user flow (stream replay).** A small set of separately crawled X accounts is replayed
  through Kafka, ingested with Spark Structured Streaming into a Bronze/Silver/Gold lakehouse, converted
  into the same tensor format, and scored by the trained model. The predictions are queryable with Trino.

The emphasis is on the data engineering: ingestion, layered storage with data-quality gates,
orchestration, and producing ML-ready data at a scale that does not fit in a single machine's memory.

> The full benchmark is not redistributed here. TwiBot-22 belongs to its authors (Feng et al., 2022);
> this project only processes it.

---

## Architecture

```mermaid
flowchart LR
  subgraph K8S["Kubernetes cluster (Kind locally, GKE in the cloud) - namespace bigdata"]
    AF["Apache Airflow 3.0.6<br/>(LocalExecutor, PostgreSQL 16)"]

    subgraph CRAWL["Crawled-user flow"]
      direction LR
      C[("MinIO: crawled<br/>user.json, tweet_0.json, edge.csv")]
      RP["Spark replay job"]
      K[["Kafka topics<br/>users / tweets / edges"]]
      IN["Spark Structured Streaming<br/>(availableNow)"]
      B[("bronze-delta")]
      S[("silver-delta")]
      G[("gold-delta<br/>features, text, edges")]
      PT[("gold-delta/pt<br/>tensors")]
      C --> RP --> K --> IN --> B --> S --> G --> PT
    end

    subgraph BENCH["TwiBot-22 benchmark flow"]
      direction LR
      TS[("MinIO: silver/twibot22<br/>raw JSONL + CSV, 109 GB")]
      TD["Spark to_delta.py"]
      TG[("gold<br/>Delta tables")]
      TP["Spark twibot22_to_pt.py"]
      TT[("gold/pt<br/>tensors + user_text")]
      TS --> TD --> TG --> TP --> TT
    end

    ML["MLflow<br/>tracking + registry"]
    TR["Trino<br/>SQL over Delta"]
  end

  subgraph GPU["Local GPU workstation (via kubectl port-forward)"]
    EM["embed.py<br/>RoBERTa"]
    TRN["train.py<br/>BotRGCN"]
    PR["predict.py"]
  end

  AF -. "SparkSubmitOperator" .-> RP
  AF -. orchestrates .-> TP
  TT --> EM --> TRN --> ML
  PT --> PR
  ML --> PR
  PR --> P[("gold-delta/predictions")]
  P --> TR
```

Dotted arrows are orchestration (Airflow submits Spark jobs), solid arrows are data movement. All
datasets live in MinIO; Spark reads and writes them through the S3A connector.

## Technology stack

| Technology | Version | Role in this project |
|---|---|---|
| Kubernetes (Kind / GKE) + Helm | Airflow chart 1.18.0 | Runs every service; one umbrella chart for local and cloud |
| MinIO | `pgsty/minio:latest` | S3-compatible object storage for all buckets |
| Apache Spark | 3.5.3 | Batch ETL, Structured Streaming ingestion, tensor export (pods via Spark-on-K8s) |
| Delta Lake | 3.2.1 | Table format for every Bronze/Silver/Gold dataset |
| Apache Kafka | 3.8.0 (KRaft) | Message buffer for replaying crawled data; Kafka UI (kafbat) for inspection |
| Apache Airflow | 3.0.6, LocalExecutor | Orchestrates the Spark jobs as DAGs |
| PostgreSQL | 16 | Airflow metadata database |
| MLflow | 2.17.2 | Experiment tracking and model registry (`botrgcn`) |
| Trino | chart 1.45.0 | SQL over the Delta tables (file metastore) |
| PyTorch, PyTorch Geometric, Hugging Face Transformers | — | Downstream: RoBERTa embeddings, BotRGCN training and inference |

## End-to-end pipeline

### Crawled-user flow (orchestrated by Airflow)

| Stage | Component | Input | Processing | Output |
|---|---|---|---|---|
| Raw storage | MinIO | Crawled X data (uploaded manually) | — | `crawled/user.json`, `crawled/tweet_0.json`, `crawled/edge.csv` |
| Replay | Spark batch job `stream_replay` | `crawled/*` | Splits users into batches of 25; each user's tweets and outgoing edges travel with it; one run id per replay | Kafka topics `users_<run>`, `tweets_<run>`, `edges_<run>` |
| Bronze ingest | Spark Structured Streaming `stream_ingest` | Kafka topics | `availableNow` trigger (processes the backlog in micro-batches, then stops); parses JSON with fixed schemas; drops re-sent messages by message id | `bronze-delta/{user,tweet,edge}` (append) |
| Silver | Spark batch jobs | Bronze tables | user: deduplicate on `id`; tweet: drop `user_id`, deduplicate on `id`; edge: keep `following` edges and derive the reverse `followers` edge from each | `silver-delta/{user,tweet,edge}` (overwrite) |
| Gold | Spark batch jobs | Silver tables | `user_features`: profile metrics, account age, tweet-behaviour aggregates; `user_text`: description + 20 newest tweets; `edge`: follow edges whose both ends are known users, typed 0/1 | `gold-delta/{user_features,user_text,edge}` |
| Tensors | Spark job `gold_to_pt` (Python 3.8 + PyTorch in the image) | Gold tables | User index, normalised numeric (5) and categorical (3) features, `edge_index`/`edge_type` | `gold-delta/pt/*.pt`, `gold-delta/user_text_indexed` |
| Inference | `training/predict.py` (outside Airflow) | `gold-delta/pt`, registered model | RoBERTa embeddings, BotRGCN forward pass | `gold-delta/predictions` (id, username, bot_probability, prediction, model_uri, scored_at) |

A batch-only entry point also exists: `twibot22_bronze_pipeline` reads the `crawled` files directly into
Bronze, without Kafka.

### TwiBot-22 benchmark flow

| Stage | Component | Output |
|---|---|---|
| Upload | `scripts/upload_twibot22.py` converts the JSON arrays to JSON Lines (streamed with `ijson`) and uploads them in multipart chunks | `silver/twibot22/` (user.jsonl, tweet_0–8.jsonl, edge.csv, label.csv, split.csv) |
| Delta conversion | `spark/to_delta.py` (validated reads per entity) | `gold/{users,tweets,edges,labels,splits}` |
| Tensor export | `spark/twibot22_to_pt.py`, Airflow DAG `twibot22_training_to_pt_pipeline` | `gold/pt/*.pt` (labels, splits, edges, features), `gold/user_text` |
| Embedding | `training/embed.py` on a local GPU | `des_tensor.pt`, `tweets_tensor.pt` uploaded back to `gold/pt` |
| Training | `training/train.py` on a local GPU | MLflow runs; model registered as `botrgcn` |

`to_delta.py` is submitted manually through the `spark-submitter` pod; it has no DAG.

## Data lake layers (crawled flow)

| Layer | Bucket | Purpose | Write mode |
|---|---|---|---|
| Raw | `crawled` | Source files as collected | — |
| Bronze | `bronze-delta` | Source records with an enforced schema, no business transformation | append (stream) / overwrite (batch DAG) |
| Silver | `silver-delta` | Deduplicated and standardised user, tweet and edge tables | overwrite |
| Gold | `gold-delta` | Model-oriented features, text inputs, typed graph edges, tensors, predictions | overwrite |

Every layer is followed by a validation job that fails the DAG run if a check does not hold:

| Validator | Checks |
|---|---|
| `validate_bronze` | row count equals the source; column names and types equal the source schema; required keys (`id`, `author_id`, `user_id`, `source_id`, `relation`, `target_id`) are not null or empty |
| `validate_silver` | user/tweet counts equal the number of distinct Bronze ids; tweet `user_id` removed; edges contain exactly one `followers` row per `following` row; schemas match; required keys present |
| `validate_gold` | one row per Silver user in each user-level table, no missing users; required feature columns present; edges recomputed from Silver match; tweet lists capped at 20 |

**Deduplication.** Silver uses `dropDuplicates(["id"])` for users and tweets. The validator guarantees the
result has exactly one row per distinct Bronze id, but Spark keeps an arbitrary row among duplicates, so
*which* duplicate survives is not deterministic. On the streaming path, an earlier dedupe on the Kafka
message key removes rows re-sent by the at-least-once Kafka sink.

## Airflow orchestration

All Spark work is submitted by one factory, [`airflow/dags/spark_k8s.py`](airflow/dags/spark_k8s.py): a
`SparkSubmitOperator` in cluster mode that starts driver and executor pods from the `spark-jobs` image,
injects MinIO credentials from a Kubernetes secret, and retries twice with a one-minute delay (jobs
overwrite their output, so retries are safe). DAGs use the Airflow 3 SDK (`airflow.sdk.dag`), have no
schedule (manual trigger), and start paused. Each layer DAG triggers the next one:

```mermaid
flowchart LR
  subgraph stream["twibot22_stream_pipeline"]
    r[stream_replay_job] --> i[stream_ingest_job] --> vb[validate_bronze]
  end
  subgraph silver["twibot22_silver_pipeline"]
    se[silver_edge_job] --> st[silver_tweet_job] --> su[silver_user_job] --> vs[validate_silver]
  end
  subgraph gold["twibot22_gold_pipeline"]
    gu[gold_user_job] --> gt[gold_text_job] --> ge[gold_edge_job] --> vg[validate_gold]
  end
  subgraph topt["twibot22_to_pt_pipeline"]
    gp[gold_to_pt_job]
  end
  vb -- TriggerDagRunOperator --> se
  vs -- TriggerDagRunOperator --> gu
  vg -- TriggerDagRunOperator --> gp
```

| DAG | Tasks | Notes |
|---|---|---|
| `twibot22_stream_pipeline` | replay → ingest → validate_bronze → trigger silver | Entry point used for the demo |
| `twibot22_bronze_pipeline` | edge → tweet → user → validate_bronze → trigger silver | Batch alternative to the stream DAG |
| `twibot22_silver_pipeline` | edge → tweet → user → validate_silver → trigger gold | |
| `twibot22_gold_pipeline` | user → text → edge → validate_gold → trigger to_pt | |
| `twibot22_to_pt_pipeline` | gold_to_pt_job | Crawled-user tensors |
| `twibot22_training_to_pt_pipeline` | twibot22_to_pt_job (4 GB driver, 2 × 4 GB executors) | TwiBot-22 training tensors; run once |

Tasks inside a DAG run one at a time (`max_active_tasks=1`), so a single-node cluster is not
oversubscribed.

## Project structure

```text
.
├── airflow/
│   ├── Dockerfile            # apache/airflow:3.0.6 + Java + Spark provider; DAGs baked in
│   └── dags/                 # six DAGs + spark_k8s.py (SparkSubmitOperator factory)
├── jobs/                     # thin Spark entry points, one per Airflow task (bronze/silver/gold/stream/twibot22)
├── spark/
│   ├── Dockerfile            # apache/spark:3.5.3 + Python 3.12, hadoop-aws, Delta, Kafka jars, PyTorch (CPU)
│   ├── config/               # SparkSession with Delta + S3A, bucket paths (crawled flow)
│   ├── bronze/ silver/ gold/ # crawled-flow transformations and schemas
│   ├── stream/               # Kafka replay (producer) and Structured Streaming ingest (consumer)
│   ├── modules/              # TwiBot-22 readers/validators used by to_delta.py
│   ├── to_delta.py           # TwiBot-22 raw -> Delta
│   └── twibot22_to_pt.py     # TwiBot-22 Delta -> BotRGCN tensors
├── training/                 # embed.py, train.py, predict.py, evaluate.py, model.py (run on a GPU host)
├── k8s/
│   ├── chart/                # umbrella Helm chart: MinIO, MLflow, Kafka, Trino, Postgres, Spark RBAC
│   ├── airflow/              # official Airflow Helm chart (1.18.0) + values
│   └── gke/values.yaml       # GKE overrides
├── scripts/
│   ├── gke/                  # 1_cluster -> 2_images -> 3_deploy -> 4_data (copy buckets Kind -> GKE)
│   ├── demo/                 # 0_forward (port-forwards), 1_train, 2_stream, 3_predict, 4_query
│   ├── bench/                # Spark resource-configuration benchmark
│   ├── five_v.py / .sh       # measured dataset profile (volume, veracity, velocity, memory check)
│   └── upload_twibot22.py    # TwiBot-22 JSON -> JSONL upload to MinIO
└── docs/                     # architecture sketch, experiment write-up
```

## Getting started

### Prerequisites

- Docker, `kubectl`, `helm`, and either [Kind](https://kind.sigs.k8s.io/) or a GCP project with `gcloud`.
- Python 3.12 with `requirements.txt` installed, for the upload and training scripts.
- The TwiBot-22 dataset (request it from its authors), and an NVIDIA GPU for embedding and training.
- Roughly 150 GB of free disk for MinIO when processing the full benchmark.

### Option A: Google Kubernetes Engine (scripted)

```bash
export PROJECT=<your-gcp-project-id>
./scripts/gke/1_cluster.sh     # 3 x e2-standard-4 cluster + Artifact Registry repo
docker build -f spark/Dockerfile -t spark-jobs:latest .
docker build -t twibot22-airflow:latest airflow/
./scripts/gke/2_images.sh      # tag and push both images
./scripts/gke/3_deploy.sh      # umbrella chart + Airflow
BUCKETS=all ./scripts/gke/4_data.sh   # copy every bucket and the MLflow DB from a local Kind cluster
```

`4_data.sh` assumes the data was first prepared on a local Kind cluster. Without one, port-forward the
GKE MinIO and upload the data directly (below).

### Option B: local Kind cluster

There is no single setup script for Kind; these commands mirror `scripts/gke/3_deploy.sh` with the
local image settings from `k8s/chart/values.yaml` and `k8s/airflow/values.yaml`:

```bash
kind create cluster --name data-engineer-twibot22
docker build -f spark/Dockerfile -t spark-jobs:latest .
docker build -t twibot22-airflow:latest airflow/
kind load docker-image spark-jobs:latest twibot22-airflow:latest --name data-engineer-twibot22

helm upgrade --install data-engineer-twibot22 k8s/chart -n bigdata --create-namespace
helm upgrade --install airflow k8s/airflow/airflow-1.18.0.tgz -n bigdata -f k8s/airflow/values.yaml
kubectl -n bigdata get pods    # wait until everything is Running
```

### Load the data

```bash
./scripts/demo/0_forward.sh    # keep open: MinIO 9000/9001, MLflow 5000, Airflow 8081, Kafka UI 8082, Trino 8080
```

- **TwiBot-22:** set `TWIBOT_PATH` in `scripts/upload_twibot22.py` to your copy of the dataset, then run
  `python scripts/upload_twibot22.py` (`MINIO_ENDPOINT` defaults to `http://localhost:9000`).
- **Crawled data:** upload `user.json`, `tweet_0.json` and `edge.csv` (TwiBot-22 field layout) to the
  `crawled` bucket, for example through the MinIO console. The crawler itself is not part of this repository.

MinIO credentials are the development defaults in `k8s/chart/values.yaml` (also stored in the
`minio-creds` secret). Change them before exposing the cluster.

### Run the pipelines

```bash
./scripts/demo/2_stream.sh     # triggers stream -> silver -> gold -> to_pt and watches the Spark pods
./scripts/demo/3_predict.sh    # scores crawled users with the latest registered botrgcn model
./scripts/demo/4_query.sh      # registers the Delta tables in Trino and prints layer sizes and predictions
```

TwiBot-22 training data: run `spark/to_delta.py` through the `spark-submitter` pod (the
`spark-submit` arguments are in `note.txt`), trigger `twibot22_training_to_pt_pipeline` in Airflow, then
on the GPU host run `python training/embed.py` and `./scripts/demo/1_train.sh <seed>` (`OFFLINE=0`
re-downloads the tensors from MinIO).

### Verify

- Airflow (http://localhost:8081): every task green; validator logs print `PASS` lines with counts.
- Kafka UI (http://localhost:8082): `users_<run>`, `tweets_<run>`, `edges_<run>` topics.
- `4_query.sh`: row counts per layer, one Delta commit per streaming micro-batch, prediction summary.

### Stop

```bash
kind delete cluster --name data-engineer-twibot22
# GKE:
gcloud container clusters delete twibot22 --zone asia-southeast1-a --project "$PROJECT"
```

## Validation and results

All figures below come from runs of this code; extrapolations are marked as estimates.

**Crawled flow (last run):** Bronze holds 553 users, 5,237 tweets and 53 edges after the streaming
ingest (the tweet table was written in three micro-batch commits); Gold and predictions each hold 553 users. The registered
model labels 192 accounts as bots (34.7%). The crawled accounts are unlabeled, so this is a prediction
distribution, not an accuracy figure.

**Dataset profile** (`scripts/five_v.py`, local Kind cluster, Spark `local[4]`; full output in
[`five_v.md`](five_v.md)):

| Measure | Value |
|---|---|
| Raw size | 109.11 GB (tweets 101.67 GB, edges 6.64 GB, users 0.76 GB) |
| Rows | 1,000,000 users; 88,217,457 tweets; 170,185,937 edges (14 relation types) |
| Full Spark scan | tweets 6,865 s; edges 435 s; users 80 s |
| Integrity | no duplicate user ids or edges; every tweet author exists; all 3,743,634 follow edges connect known users |
| Single-machine check | a 200k-tweet pandas sample extrapolates to ≥ 102 GB of RAM against 50.5 GB available (estimate) |

**Spark resource configuration** (follow-graph stage over the 6.64 GB edge file, GKE 3 × e2-standard-4,
one run per setting; [`resource_scaling.csv`](resource_scaling.csv)):

| Change from baseline (2 executors × 2 cores × 4 GB, 200 partitions) | Time (s) |
|---|---|
| Baseline | 160.2 |
| 1 executor / 4 executors | 220.9 / 145.2 |
| 1 core / 3 cores per executor | 233.2 / 150.0 |
| 2 GB / 8 GB executor memory | 153.0 / 227.0 |
| 50 / 800 shuffle partitions | **123.8** / 252.2 |

Beyond 4 cores the stage is I/O-bound on the single MinIO instance; the partition count mattered more
than hardware. The same edge extraction in the original single-process BotRGCN preprocessing ran at about
18,000 edges/s, about 2.6 h for all edges (estimate), against 123.8 s in Spark.

**Downstream model** (BotRGCN on the official TwiBot-22 test split, 5 seeds;
[`training/phase6_4branch_eval_summary.csv`](training/phase6_4branch_eval_summary.csv)): bot-class F1
0.577 ± 0.009, ROC-AUC 0.796 ± 0.004, PR-AUC 0.660 ± 0.006.

## Engineering decisions

- **One Helm chart for local and cloud.** Kind was used for development and the full 109 GB processing;
  GKE runs the same chart with only image locations and storage size overridden. MinIO keeps the storage
  API identical in both places (S3A in Spark, `s3://` in Trino and the Python clients).
- **Spark on Kubernetes in cluster mode, submitted by Airflow.** Each task is an isolated driver pod, so
  Airflow stays a lightweight scheduler (LocalExecutor) and Spark dependencies live only in the
  `spark-jobs` image.
- **Validation as a DAG task, not inside every job.** Each layer ends with a validator that reconciles
  counts and schemas against the previous layer, and the next DAG is only triggered when it passes.
- **Kafka replay instead of a live crawler.** Replaying stored records gives a repeatable streaming input.
  `availableNow` processes the backlog and stops, so streaming fits into a batch-orchestrated DAG; this is
  micro-batch ingestion, not a continuously running stream.
- **Hybrid GPU.** Embedding and training need a GPU, which the free-tier GKE account could not provide,
  so they run on a local workstation that reads and writes the same MinIO and MLflow over port-forwards.
- **Graph reduction in Spark.** The model only needs user-to-user follow edges, so Spark reduces 170M
  heterogeneous edges to 3.7M follow edges before tensor export.

## Limitations and future work

**Current limitations**

- The crawler and the crawled-data upload are not in the repository; the `crawled` bucket is filled manually.
- `to_delta.py`, embedding, training and inference run outside Airflow (manual commands).
- Silver deduplication keeps an arbitrary row per id; it should order by a timestamp to be deterministic.
- `spark/modules/session.py` and the Trino catalog hard-code the development MinIO credentials instead of
  reading the Kubernetes secret.
- No automated tests or CI; correctness relies on the validator jobs.
- Single MinIO instance: the I/O bottleneck seen in the resource experiment.
- Crawled-user features are normalised with the crawled set's own statistics rather than the training
  statistics, which weakens predictions on out-of-distribution users.
- Each benchmark configuration was run once; differences under about 10% are within noise.

**Possible next steps**

- Orchestrate `to_delta`, embedding (on a GPU node pool), training and inference as DAG tasks.
- Deterministic deduplication and incremental (merge-based) Silver writes.
- Read all credentials from Kubernetes secrets; add unit tests for the transformations and CI.
- Normalise inference features with the training statistics; add threshold tuning on the validation split.

## Acknowledgements and references

- S. Feng et al., *TwiBot-22: Towards Graph-Based Twitter Bot Detection*, NeurIPS 2022 Datasets and
  Benchmarks Track. Dataset and benchmark code: https://github.com/LuoUndergradXJTU/TwiBot-22
- S. Feng, H. Wan, N. Wang, M. Luo, *BotRGCN: Twitter Bot Detection with Relational Graph Convolutional
  Networks*, ASONAM 2021. `training/model.py` and the tensor layout follow the benchmark's BotRGCN code.
- Built with Apache Spark, Delta Lake, Apache Kafka, Apache Airflow, MinIO, MLflow and Trino.
