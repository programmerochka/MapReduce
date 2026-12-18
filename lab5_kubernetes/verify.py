"""Download Kubernetes results and compare every pair with the completed DZ3 run."""
import hashlib
import json
from pathlib import Path

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parent
PROJECT = ROOT.parent
KEYS = ROOT / "tools"
TARGET = ROOT / "results"
TARGET.mkdir(exist_ok=True)
client = boto3.client("s3", endpoint_url="http://127.0.0.1:19000",
    aws_access_key_id=(KEYS / "access-key").read_text(),
    aws_secret_access_key=(KEYS / "secret-key").read_text(),
    config=Config(s3={"addressing_style": "path"}))
reference = PROJECT / "lab4_zookeeper/work/20261216-222003-fencing/reduce-epoch-2-B"
expected = json.loads((PROJECT / "lab4_zookeeper/control_dz3.json").read_text(encoding="utf-8"))
all_rows = []
for r in range(8):
    name = f"part-{r:05d}"
    target = TARGET / name
    actual = client.get_object(Bucket="dataset", Key=f"lab5/result/{name}")["Body"].read()
    target.write_bytes(actual)
    sha = hashlib.sha256(actual).hexdigest()
    previous = (reference / name).read_bytes() if (reference / name).exists() else None
    if sha != expected["parts_sha256"][r] or (previous is not None and actual != previous):
        raise AssertionError(f"Result differs from DZ3 at {name}")
    for line in actual.decode("utf-8").splitlines():
        key, vacancies, salaries, median = line.split("\t")
        all_rows.append((int(vacancies), key, int(salaries), median))
top = sorted(all_rows, key=lambda x: (-x[0], x[1]))[:10]
summary = {"stacks": len(all_rows),
           "vacancy_occurrences": sum(row[0] for row in all_rows),
           "salary_occurrences": sum(row[2] for row in all_rows),
           "median_sum": sum(float(row[3]) for row in all_rows if row[3]),
           "identical_parts": 8,
           "top_10": [{"pair": row[1].replace("|", " + "), "vacancies": row[0],
                       "salaries": row[2], "median_net": row[3]} for row in top]}
assert summary["stacks"] == 30224
assert summary["vacancy_occurrences"] == 231925
assert summary["salary_occurrences"] == 143228
assert summary["median_sum"] == 82114972.0
(TARGET / "verification.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
print(json.dumps(summary, ensure_ascii=False, indent=2))
