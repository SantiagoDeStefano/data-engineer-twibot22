"""Batch inference: BotRGCN (trained on TwiBot-22) scores the crawled users, writes gold-delta/predictions.

Inputs come from the crawled Gold layer built by the Airflow to_pt pipeline:
  gold-delta/pt/{edge_index,edge_type,num_properties_tensor,cat_properties_tensor}.pt
  gold-delta/user_text_indexed (idx, id, description, tweets) -> RoBERTa des/tweet embeddings (embed.py logic)
  gold-delta/user_features     (id, username)

Run locally (GPU) with MinIO on :9000 and MLflow on :5000 port-forwarded:
    python predict.py            # latest registered version
    python predict.py 3          # a specific version
"""
import io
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
from embed import MAX_TWEETS_PER_USER, embed_texts, load_user_text, minio_storage_options

BUCKET = 'gold-delta'
GOLD = f's3://{BUCKET}'
OUT_URI = f'{GOLD}/predictions'
MLFLOW_TRACKING_URI = os.environ.get('MLFLOW_TRACKING_URI', 'http://localhost:5000')
MODEL_NAME = 'botrgcn'
TENSORS = ['edge_index', 'edge_type', 'num_properties_tensor', 'cat_properties_tensor']


def load_tensor(s3, name):
    body = s3.get_object(Bucket=BUCKET, Key=f'pt/{name}.pt')['Body'].read()
    return torch.load(io.BytesIO(body))


def embed_descriptions(texts):
    out = torch.zeros((len(texts), 768), dtype=torch.float32)
    idx = [i for i, t in enumerate(texts) if isinstance(t, str) and t]
    if idx:
        out[torch.tensor(idx)] = embed_texts([texts[i] for i in idx])
    return out


def embed_tweets(per_user):
    users, texts = [], []
    for i, tweets in enumerate(per_user):
        for t in (tweets or [])[:MAX_TWEETS_PER_USER]:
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

    import boto3
    s3 = boto3.client('s3', endpoint_url=embed.MINIO_ENDPOINT, aws_access_key_id=embed.MINIO_ACCESS_KEY,
                      aws_secret_access_key=embed.MINIO_SECRET_KEY, region_name='us-east-1')
    t = {name: load_tensor(s3, name) for name in TENSORS}

    # Rows are tensor idx: descriptions/tweets come back already ordered by idx.
    descriptions, tweets = load_user_text(uri=f'{GOLD}/user_text_indexed', storage_options=opts)
    ids = (DeltaTable(f'{GOLD}/user_text_indexed', storage_options=opts)
           .to_pandas(columns=['idx', 'id']).sort_values('idx')['id'].to_numpy())
    n = len(ids)
    if t['num_properties_tensor'].shape[0] != n:
        raise ValueError(f'pt has {t["num_properties_tensor"].shape[0]} users, user_text_indexed has {n}')
    print(f'{n} users, {t["edge_index"].shape[1]} edges')

    embed.tokenizer = embed.AutoTokenizer.from_pretrained('roberta-base')
    embed.model = embed.AutoModel.from_pretrained('roberta-base').to(embed.DEVICE).eval()
    des = embed_descriptions(descriptions)
    tw = embed_tweets(tweets)

    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    model_uri = f'models:/{MODEL_NAME}/{version}'
    dev = embed.DEVICE
    model = mlflow.pytorch.load_model(model_uri, map_location=dev).eval()
    with torch.no_grad():
        logits, _ = model(des.to(dev), tw.to(dev),
                          t['num_properties_tensor'].float().to(dev), t['cat_properties_tensor'].float().to(dev),
                          t['edge_index'].long().to(dev), t['edge_type'].long().to(dev))
    prob = torch.softmax(logits, dim=1)[:, 1].cpu().numpy()

    usernames = (DeltaTable(f'{GOLD}/user_features', storage_options=opts)
                 .to_pandas(columns=['id', 'username']).set_index('id')['username'])
    out = pd.DataFrame({
        'id': ids,
        'username': usernames.reindex(ids).to_numpy(),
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
