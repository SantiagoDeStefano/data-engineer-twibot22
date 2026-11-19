"""Batch inference: score crawled users with the registered BotRGCN, write gold-delta/predictions.

Reads the crawled Gold layer (user_features, user_text, edge), builds the same 4 inputs as
to_pt.py + embed.py (RoBERTa des/tweets, z-scored num props, cat props, followers/following graph),
loads `botrgcn` from the MLflow registry and writes id, username, bot_probability, prediction.

Run locally (GPU) with MinIO on :9000 and MLflow on :5000 port-forwarded:
    python predict.py            # latest registered version
    python predict.py 3          # a specific version
"""
import os
import sys

import mlflow
import mlflow.pytorch
import numpy as np
import pandas as pd
import pyarrow as pa
import torch
from deltalake import DeltaTable, write_deltalake

import embed
from embed import MAX_TWEETS_PER_USER, embed_texts, minio_storage_options

GOLD = 's3://gold-delta'
OUT_URI = f'{GOLD}/predictions'
MLFLOW_TRACKING_URI = os.environ.get('MLFLOW_TRACKING_URI', 'http://localhost:5000')
MODEL_NAME = 'botrgcn'
NUM_COLS = ['followers', 'active_days', 'screen_name_length', 'following', 'tweets']  # to_pt.py order
CAT_COLS = ['protected', 'verified', 'default_profile_image']


def normalize_column(a):
    """Same z-score as to_pt.py / preprocess_1 (over the scored population)."""
    arr = np.asarray(a, dtype=np.float32)
    std = arr.std() if arr.size else 0.0
    arr = (arr - arr.mean()) / std if std > 0 else np.zeros_like(arr)
    return np.nan_to_num(arr).reshape(-1, 1)


def read(name, opts, columns=None):
    return DeltaTable(f'{GOLD}/{name}', storage_options=opts).to_pandas(columns=columns)


def embed_descriptions(texts):
    out = torch.zeros((len(texts), 768), dtype=torch.float32)
    idx = [i for i, t in enumerate(texts) if isinstance(t, str) and t]
    if idx:
        out[torch.tensor(idx)] = embed_texts([texts[i] for i in idx])
    return out


def embed_tweets(per_user):
    users, texts = [], []
    for i, tweets in enumerate(per_user):
        for t in list(tweets)[:MAX_TWEETS_PER_USER]:
            if isinstance(t, str) and t:
                users.append(i)
                texts.append(t)
    total = torch.zeros((len(per_user), 768), dtype=torch.float32)
    count = torch.zeros(len(per_user), dtype=torch.float32)
    if texts:
        u = torch.tensor(users)
        total.index_add_(0, u, embed_texts(texts))
        count.index_add_(0, u, torch.ones(len(users)))
    nz = count > 0
    total[nz] /= count[nz].unsqueeze(1)
    return total


def main():
    version = sys.argv[1] if len(sys.argv) > 1 else 'latest'
    opts = minio_storage_options()

    users = read('user_features', opts).sort_values('id').reset_index(drop=True)
    idx = {uid: i for i, uid in enumerate(users['id'])}
    text = read('user_text', opts).set_index('id').reindex(users['id'])
    edges = read('edge', opts, ['source_id', 'target_id', 'etype'])
    edges = edges[edges['source_id'].isin(idx) & edges['target_id'].isin(idx)]
    print(f'{len(users)} users, {len(edges)} edges')

    num = torch.from_numpy(np.concatenate(
        [normalize_column(users[c].fillna(0).to_numpy(np.float64)) for c in NUM_COLS], axis=1))
    cat = torch.from_numpy(users[CAT_COLS].fillna(0).to_numpy(np.float32))
    edge_index = torch.tensor(
        [edges['source_id'].map(idx).to_numpy(), edges['target_id'].map(idx).to_numpy()], dtype=torch.long)
    edge_type = torch.tensor(edges['etype'].to_numpy(), dtype=torch.long)

    embed.tokenizer = embed.AutoTokenizer.from_pretrained('roberta-base')
    embed.model = embed.AutoModel.from_pretrained('roberta-base').to(embed.DEVICE).eval()
    des = embed_descriptions(text['description'].tolist())
    tweets = embed_tweets([t if t is not None else [] for t in text['tweets'].tolist()])

    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    model_uri = f'models:/{MODEL_NAME}/{version}'
    model = mlflow.pytorch.load_model(model_uri, map_location=embed.DEVICE).eval()
    dev = embed.DEVICE
    with torch.no_grad():
        logits, _ = model(des.to(dev), tweets.to(dev), num.to(dev), cat.to(dev),
                          edge_index.to(dev), edge_type.to(dev))
    prob = torch.softmax(logits, dim=1)[:, 1].cpu().numpy()

    out = pd.DataFrame({
        'id': users['id'],
        'username': users['username'],
        'bot_probability': prob.astype(np.float64),
        'prediction': np.where(prob >= 0.5, 'bot', 'human'),
        'model_uri': model_uri,
        'scored_at': pd.Timestamp.now(tz='UTC'),
    })
    write_deltalake(OUT_URI, pa.Table.from_pandas(out, preserve_index=False),
                    mode='overwrite', schema_mode='overwrite', storage_options=opts)
    print(out['prediction'].value_counts().to_string())
    print(f'wrote {len(out)} predictions to {OUT_URI}')


if __name__ == '__main__':
    main()
