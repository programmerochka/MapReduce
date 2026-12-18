"""Kubernetes indexed Map and Reduce jobs for the exact DZ3 pair calculation."""
import argparse
import json
import os
import tempfile
from pathlib import Path

from step_mapreduce import SPLIT, REDUCERS, describe_source, map_task, reduce_task, s3_client


def index():
    return int(os.environ["JOB_COMPLETION_INDEX"])


def memory_peak():
    for name in ("/sys/fs/cgroup/memory.peak", "/sys/fs/cgroup/memory/memory.max_usage_in_bytes"):
        path = Path(name)
        if path.exists():
            return int(path.read_text().strip())
    return None


def run_map(args):
    source = describe_source(args.source)
    i = index()
    blocks = (source["size"] + SPLIT - 1) // SPLIT
    if i >= blocks:
        raise ValueError(f"Map index {i} exceeds {blocks} blocks")
    with tempfile.TemporaryDirectory() as temp:
        count, nbytes, emitted = map_task((i, source, i*SPLIT,
            min((i+1)*SPLIT, source["size"]), 2, temp, True, -1, False, None))
        client = s3_client()
        for r in range(REDUCERS):
            p = Path(temp, f"map-{i:04d}-r{r:02d}")
            client.upload_file(str(p), args.bucket, f"{args.prefix}/map/{p.name}")
        print(json.dumps({"phase":"map","index":i,"blocks":blocks,
                          "records":count,"bytes":nbytes,"emitted":emitted,
                          "source_etag":source["etag"],
                          "cgroup_memory_peak":memory_peak()}), flush=True)


def run_reduce(args):
    r = index()
    if r >= REDUCERS:
        raise ValueError(f"Reducer index {r} exceeds {REDUCERS}")
    client = s3_client()
    with tempfile.TemporaryDirectory() as temp:
        prefix = f"{args.prefix}/map/"
        found = []
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=args.bucket, Prefix=prefix):
            for item in page.get("Contents", []):
                name = item["Key"].rsplit("/", 1)[-1]
                if name.endswith(f"-r{r:02d}"):
                    client.download_file(args.bucket, item["Key"], str(Path(temp, name)))
                    found.append(name)
        if len(found) != args.blocks:
            raise RuntimeError(f"Reducer {r}: found {len(found)} maps, expected {args.blocks}")
        reduce_task((r, temp, 30, False, None))
        part = Path(temp, f"part-{r:05d}")
        client.upload_file(str(part), args.bucket, f"{args.prefix}/result/{part.name}")
        print(json.dumps({"phase":"reduce","index":r,"maps":len(found),
                          "result_bytes":part.stat().st_size,
                          "cgroup_memory_peak":memory_peak()}), flush=True)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("phase", choices=["map", "reduce"])
    p.add_argument("--source", default="s3://dataset/it_vacancies_2024.csv")
    p.add_argument("--bucket", default="dataset")
    p.add_argument("--prefix", default="lab5")
    p.add_argument("--blocks", type=int, default=13)
    a = p.parse_args()
    (run_map if a.phase == "map" else run_reduce)(a)


if __name__ == "__main__":
    main()
