"""Upload the DZ3 source file to the RustFS instance reached via port forwarding."""
from pathlib import Path
import boto3
from botocore.config import Config

root = Path(__file__).resolve().parent
client = boto3.client("s3", endpoint_url="http://127.0.0.1:19000",
    aws_access_key_id=(root / "tools/access-key").read_text(),
    aws_secret_access_key=(root / "tools/secret-key").read_text(),
    config=Config(s3={"addressing_style": "path"}))
try:
    client.create_bucket(Bucket="dataset")
except client.exceptions.BucketAlreadyOwnedByYou:
    pass
source = root.parent / "it_vacancies_2024.csv"
client.upload_file(str(source), "dataset", source.name)
head = client.head_object(Bucket="dataset", Key=source.name)
assert head["ContentLength"] == 847619384
print(f"s3://dataset/{source.name}: {head['ContentLength']} bytes, ETag {head['ETag']}")
