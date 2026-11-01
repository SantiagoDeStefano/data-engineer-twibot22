"""preprocess_2.py on Gold: RoBERTa embeddings of user descriptions and tweets."""
import json
import os

import boto3
import pyarrow.compute as pc
import torch
from botocore.config import Config
from deltalake import DeltaTable
from tqdm import tqdm
from transformers import AutoModel, AutoTokenizer

MINIO_ENDPOINT = os.environ.get('MINIO_ENDPOINT', 'http://localhost:9000')
MINIO_ACCESS_KEY = os.environ.get('MINIO_ACCESS_KEY', 'admin')
MINIO_SECRET_KEY = os.environ.get('MINIO_SECRET_KEY', 'admin123')
USER_TEXT_URI = 's3://gold/user_text'
PT_BUCKET, PT_PREFIX = 'gold', 'pt'
OUT_DIR = './processed_data'

MAX_LENGTH = 50
MAX_TWEETS_PER_USER = 20
BATCH_SIZE = int(os.environ.get('EMBED_BATCH_SIZE', '64'))
TWEET_FLUSH_SIZE = int(os.environ.get('TWEET_FLUSH_SIZE', '2048'))

DEVICE = torch.device('cuda:0' if torch.cuda.is_available() else 'cpu')
USE_AMP = DEVICE.type == 'cuda'

tokenizer = None
model = None


def minio_storage_options():
    return {
        'AWS_ENDPOINT_URL': MINIO_ENDPOINT,
        'AWS_ACCESS_KEY_ID': MINIO_ACCESS_KEY,
        'AWS_SECRET_ACCESS_KEY': MINIO_SECRET_KEY,
        'AWS_REGION': 'us-east-1',
        'AWS_ALLOW_HTTP': 'true',
    }


def load_user_text(uri=USER_TEXT_URI, storage_options=None):
    """Return descriptions and first-20 tweet lists, both indexed by tensor row (idx)."""
    dataset = DeltaTable(uri, storage_options=storage_options).to_pyarrow_dataset()
    n = dataset.count_rows()
    descriptions = [None] * n
    tweets = [[] for _ in range(n)]

    columns = ['idx', 'description', 'tweets']
    for batch in tqdm(dataset.to_batches(columns=columns), desc='loading user_text'):
        idx = batch.column('idx').to_pylist()
        des = batch.column('description').to_pylist()
        first = pc.list_slice(batch.column('tweets'), 0, MAX_TWEETS_PER_USER).to_pylist()
        for i, d, t in zip(idx, des, first):
            descriptions[i] = d
            tweets[i] = t
    return descriptions, tweets


def embed_texts(texts):
    if not texts:
        return torch.empty((0, 768), dtype=torch.float32)

    out = []
    for start in range(0, len(texts), BATCH_SIZE):
        batch = texts[start:start + BATCH_SIZE]
        encoded = tokenizer(
            batch,
            return_tensors='pt',
            padding=True,
            truncation=True,
            max_length=MAX_LENGTH,
            add_special_tokens=True,
        )
        encoded = {k: v.to(DEVICE) for k, v in encoded.items()}

        with torch.no_grad():
            if USE_AMP:
                with torch.autocast(device_type='cuda', dtype=torch.float16):
                    hidden = model(**encoded).last_hidden_state
            else:
                hidden = model(**encoded).last_hidden_state

        pooled = hidden.mean(dim=1).float().cpu()
        out.append(pooled)

    return torch.cat(out, dim=0)


def Des_embbeding(user_text):
    print('Running feature1 embedding')
    path = f'{OUT_DIR}/des_tensor.pt'
    if not os.path.exists(path):
        des_tensor = torch.zeros((len(user_text), 768), dtype=torch.float32)
        valid_idx = []
        valid_text = []

        for i, each in enumerate(user_text):
            if isinstance(each, str) and each:
                valid_idx.append(i)
                valid_text.append(each)

        embedded = embed_texts(valid_text)
        if len(valid_idx) > 0:
            des_tensor[torch.tensor(valid_idx, dtype=torch.long)] = embedded

        torch.save(des_tensor, path)
    else:
        des_tensor = torch.load(path)

    print('Finished')
    return des_tensor


def tweets_embedding(each_user_tweets):
    print('Running feature2 embedding')

    num_users = len(each_user_tweets)
    tweet_sum = torch.zeros((num_users, 768), dtype=torch.float32)
    tweet_count = torch.zeros((num_users,), dtype=torch.float32)

    pending_users = []
    pending_texts = []

    def flush_pending():
        nonlocal pending_users, pending_texts, tweet_sum, tweet_count
        if not pending_texts:
            return

        embedded = embed_texts(pending_texts)
        user_idx = torch.tensor(pending_users, dtype=torch.long)
        tweet_sum.index_add_(0, user_idx, embedded)
        tweet_count.index_add_(0, user_idx, torch.ones(len(pending_users), dtype=torch.float32))
        pending_users = []
        pending_texts = []

    for i in tqdm(range(num_users), desc='users'):
        tweets = each_user_tweets[i]
        if not tweets:
            continue

        for each_tweet in tweets[:MAX_TWEETS_PER_USER]:
            if isinstance(each_tweet, str) and each_tweet:
                pending_users.append(i)
                pending_texts.append(each_tweet)

        if len(pending_texts) >= TWEET_FLUSH_SIZE:
            flush_pending()

    flush_pending()

    tweet_tensor = torch.zeros((num_users, 768), dtype=torch.float32)
    non_zero = tweet_count > 0
    tweet_tensor[non_zero] = tweet_sum[non_zero] / tweet_count[non_zero].unsqueeze(1)
    torch.save(tweet_tensor, f'{OUT_DIR}/tweets_tensor.pt')
    print('Finished')


def upload(names):
    s3 = boto3.client(
        's3',
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version='s3v4'),
        region_name='us-east-1',
    )
    # Record the uploaded ETags so train.py knows these local copies match MinIO.
    etag_file = f'{OUT_DIR}/.etags.json'
    etags = json.load(open(etag_file)) if os.path.exists(etag_file) else {}
    for name in names:
        key = f'{PT_PREFIX}/{name}'
        s3.upload_file(f'{OUT_DIR}/{name}', PT_BUCKET, key)
        etags[name] = s3.head_object(Bucket=PT_BUCKET, Key=key)['ETag'].strip('"')
        print(f'uploaded s3://{PT_BUCKET}/{key}')
    with open(etag_file, 'w') as f:
        json.dump(etags, f)


def main():
    global tokenizer, model
    os.makedirs(OUT_DIR, exist_ok=True)
    user_text, each_user_tweets = load_user_text(storage_options=minio_storage_options())

    tokenizer = AutoTokenizer.from_pretrained('roberta-base')
    model = AutoModel.from_pretrained('roberta-base').to(DEVICE)
    model.eval()

    Des_embbeding(user_text)
    tweets_embedding(each_user_tweets)
    upload(['des_tensor.pt', 'tweets_tensor.pt'])


if __name__ == '__main__':
    main()
