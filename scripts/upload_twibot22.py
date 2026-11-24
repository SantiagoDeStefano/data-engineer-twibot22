# scripts/upload_twibot22.py
import boto3
import ijson
import json
import os
import sys
import time
from botocore.config import Config

TWIBOT_PATH = "/mnt/d/TwiBot-22"
BUCKET = "silver"
PREFIX = "twibot22"

s3 = boto3.client("s3",
    endpoint_url=os.environ.get("MINIO_ENDPOINT", "http://localhost:9000"),
    aws_access_key_id="admin",
    aws_secret_access_key="admin123",
    config=Config(signature_version="s3v4"),
    region_name="us-east-1"  # dummy, MinIO ignores it but boto3 needs it
)

# Optional: only these files, e.g.  python upload_twibot22.py tweet_8.json
ONLY = set(sys.argv[1:])


def retry(fn, what):
    for attempt in range(1, 31):
        try:
            return fn()
        except Exception as e:
            if attempt == 30:
                raise
            print(f"  retry {attempt}/30 {what}: {type(e).__name__}", flush=True)
            time.sleep(10)


# 1. Upload CSVs
for f in ["edge.csv", "label.csv", "split.csv"]:
    if ONLY and f not in ONLY:
        continue
    print(f"Uploading {f}...")
    s3.upload_file(os.path.join(TWIBOT_PATH, f), BUCKET, f"{PREFIX}/{f}")

# 2. JSON to JSONL, streamed via multipart upload
jsons = ["user.json"] + [f"tweet_{i}.json" for i in range(9)]

for f in jsons:
    if ONLY and f not in ONLY:
        continue
    out_key = f"{PREFIX}/{f.replace('.json', '.jsonl')}"
    print(f"Converting {f} → {out_key}...")

    mpu = s3.create_multipart_upload(Bucket=BUCKET, Key=out_key)
    upload_id = mpu["UploadId"]
    parts = []
    buffer = []
    buffer_size = 0
    part_num = 1
    PART_SIZE = 256 * 1024 * 1024  # 256MB per part

    with open(os.path.join(TWIBOT_PATH, f), "rb") as fp:
        for obj in ijson.items(fp, "item", use_float=True):
            line = (json.dumps(obj, ensure_ascii=False) + "\n").encode("utf-8")
            buffer.append(line)
            buffer_size += len(line)

            if buffer_size >= PART_SIZE:
                body = b"".join(buffer)
                resp = retry(lambda: s3.upload_part(
                    Bucket=BUCKET, Key=out_key,
                    UploadId=upload_id, PartNumber=part_num,
                    Body=body
                ), f"part {part_num}")
                parts.append({"ETag": resp["ETag"], "PartNumber": part_num})
                print(f"  Part {part_num} ({buffer_size // 1024 // 1024}MB)")
                part_num += 1
                buffer = []
                buffer_size = 0

    # flush remaining
    if buffer:
        body = b"".join(buffer)
        resp = retry(lambda: s3.upload_part(
            Bucket=BUCKET, Key=out_key,
            UploadId=upload_id, PartNumber=part_num,
            Body=body
        ), f"part {part_num}")
        parts.append({"ETag": resp["ETag"], "PartNumber": part_num})

    s3.complete_multipart_upload(
        Bucket=BUCKET, Key=out_key,
        UploadId=upload_id,
        MultipartUpload={"Parts": parts}
    )
    print(f"  Done: {out_key}")

print("\nDone. Check localhost:9001 to verify.")