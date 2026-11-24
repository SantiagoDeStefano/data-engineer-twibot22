"""Copy MinIO buckets between two S3 endpoints (used by 4_data.sh; replaces `mc mirror`).

Built for flaky port-forward tunnels and multi-GB files:
  - each object is downloaded to a temp file first (ranged GETs, retried by boto3),
  - then uploaded in 64 MB parts, each part retried on its own,
  - objects already present with the same size are skipped, so a rerun resumes.

    python copy_buckets.py http://localhost:9000 http://localhost:9100 crawled mlflow
    python copy_buckets.py http://localhost:9000 http://localhost:9100 all     # every source bucket
"""
import os
import sys
import tempfile
import time

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

PART = 64 << 20
ATTEMPTS = 30            # tunnels reconnect within seconds; keep retrying a piece until they do
WAIT_S = 10
DOWNLOAD_CFG = TransferConfig(multipart_threshold=PART, multipart_chunksize=PART, max_concurrency=4)
RETRYABLE = (BotoCoreError, ClientError, OSError)


def client(endpoint):
    return boto3.client('s3', endpoint_url=endpoint, aws_access_key_id='admin',
                        aws_secret_access_key='admin123', region_name='us-east-1',
                        config=Config(signature_version='s3v4', retries={'max_attempts': 10},
                                      read_timeout=300, connect_timeout=30))


def retry(what, fn):
    for attempt in range(1, ATTEMPTS + 1):
        try:
            return fn()
        except RETRYABLE as e:
            if attempt == ATTEMPTS:
                raise
            print(f'    retry {attempt}/{ATTEMPTS} {what}: {type(e).__name__}', flush=True)
            time.sleep(WAIT_S)


def upload(dst, path, bucket, key, size):
    if size <= PART:
        with open(path, 'rb') as f:
            data = f.read()
        retry(key, lambda: dst.put_object(Bucket=bucket, Key=key, Body=data))
        return

    upload_id = retry(key, lambda: dst.create_multipart_upload(Bucket=bucket, Key=key)['UploadId'])
    parts = []
    try:
        with open(path, 'rb') as f:
            n = (size + PART - 1) // PART
            for i in range(1, n + 1):
                f.seek((i - 1) * PART)
                chunk = f.read(PART)
                etag = retry(f'{key} part {i}/{n}', lambda: dst.upload_part(
                    Bucket=bucket, Key=key, UploadId=upload_id, PartNumber=i, Body=chunk)['ETag'])
                parts.append({'PartNumber': i, 'ETag': etag})
                if i % 16 == 0 or i == n:
                    print(f'    {key}: {i}/{n} parts', flush=True)
        retry(key, lambda: dst.complete_multipart_upload(
            Bucket=bucket, Key=key, UploadId=upload_id, MultipartUpload={'Parts': parts}))
    except Exception:
        try:
            dst.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=upload_id)
        except Exception:
            pass
        raise


def copy_object(src, dst, bucket, key, size, tmpdir):
    path = os.path.join(tmpdir, 'object')
    retry(f'{key} (download)', lambda: src.download_file(bucket, key, path, Config=DOWNLOAD_CFG))
    try:
        upload(dst, path, bucket, key, size)
    finally:
        os.remove(path)


def main():
    src_url, dst_url, *buckets = sys.argv[1:]
    src, dst = client(src_url), client(dst_url)
    # Guard: refuse to run if both endpoints are the same MinIO (wrong port-forward / context).
    marker = 'copy-buckets-probe'
    probe_bucket = src.list_buckets()['Buckets'][0]['Name']
    src.put_object(Bucket=probe_bucket, Key=marker, Body=b'src')
    try:
        dst.head_object(Bucket=probe_bucket, Key=marker)
        sys.exit('Source and destination are the same MinIO. Check the port-forwards / kubectl contexts.')
    except ClientError:
        pass
    finally:
        src.delete_object(Bucket=probe_bucket, Key=marker)
    if buckets == ['all']:
        buckets = [b['Name'] for b in src.list_buckets()['Buckets']]
        print(f'all buckets: {buckets}')
    existing = {b['Name'] for b in dst.list_buckets()['Buckets']}

    with tempfile.TemporaryDirectory() as tmpdir:
        for bucket in buckets:
            if bucket not in existing:
                dst.create_bucket(Bucket=bucket)
            have = {}
            for page in dst.get_paginator('list_objects_v2').paginate(Bucket=bucket):
                have.update({o['Key']: o['Size'] for o in page.get('Contents', [])})

            copied = skipped = 0
            for page in src.get_paginator('list_objects_v2').paginate(Bucket=bucket):
                for obj in page.get('Contents', []):
                    key, size = obj['Key'], obj['Size']
                    if have.get(key) == size:
                        skipped += 1
                        continue
                    print(f'  {bucket}/{key} ({size / 1e6:.1f} MB)', flush=True)
                    copy_object(src, dst, bucket, key, size, tmpdir)
                    copied += 1
            print(f'{bucket}: copied {copied}, already there {skipped}')


if __name__ == '__main__':
    main()
