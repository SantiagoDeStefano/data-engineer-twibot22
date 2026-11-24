"""Copy MinIO buckets between two S3 endpoints (used by 4_data.sh; replaces `mc mirror`).

Streams each object (multipart for big ones) and skips objects already copied with the same size.
    python copy_buckets.py http://localhost:9000 http://localhost:9100 crawled mlflow
    python copy_buckets.py http://localhost:9000 http://localhost:9100 all     # every source bucket
"""
import sys
import time

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

ATTEMPTS = 20  # the port-forward tunnels reconnect within seconds; keep retrying a file until they do


def client(endpoint):
    return boto3.client('s3', endpoint_url=endpoint, aws_access_key_id='admin',
                        aws_secret_access_key='admin123', region_name='us-east-1',
                        config=Config(signature_version='s3v4', retries={'max_attempts': 10}))


def copy_object(src, dst, bucket, key, cfg):
    for attempt in range(1, ATTEMPTS + 1):
        try:
            body = src.get_object(Bucket=bucket, Key=key)['Body']
            dst.upload_fileobj(body, bucket, key, Config=cfg)
            return
        except (BotoCoreError, ClientError, OSError) as e:
            if attempt == ATTEMPTS:
                raise
            print(f'  retry {attempt}/{ATTEMPTS} {bucket}/{key}: {type(e).__name__}', flush=True)
            time.sleep(10)


def main():
    src_url, dst_url, *buckets = sys.argv[1:]
    src, dst = client(src_url), client(dst_url)
    if buckets == ['all']:
        buckets = [b['Name'] for b in src.list_buckets()['Buckets']]
        print(f'all buckets: {buckets}')
    existing = {b['Name'] for b in dst.list_buckets()['Buckets']}
    cfg = TransferConfig(multipart_threshold=64 << 20, multipart_chunksize=64 << 20)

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
                copy_object(src, dst, bucket, key, cfg)
                copied += 1
                print(f'  {bucket}/{key} ({size / 1e6:.1f} MB)', flush=True)
        print(f'{bucket}: copied {copied}, already there {skipped}')


if __name__ == '__main__':
    main()
