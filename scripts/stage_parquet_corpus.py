# /// script
# requires-python = ">=3.12"
# dependencies = ["boto3==1.40.0"]
# ///
"""Drop scenario F's corpus, about 1 TB of large Parquet files, into a stage's Bronze bucket on the provider.

Uploading a terabyte from a workstation would take a day and pay egress. Instead this uploads ONE seed file built
by `prepare_taxi_parquet.py` (10 GB, so 100 files make 1 TB), then has the object store copy it server-side until
the corpus reaches `--target-tb`. The files are dealt round-robin over `--entities` Silver entities,
`taxi/trips_00/part-00000.parquet`, `taxi/trips_01/part-00001.parquet`, ...: Floe runs a domain's entities in
parallel but one entity's files one after another. Every file is the same real taxi data, so the totals Gold must
reproduce are the seed's multiplied by the number of files, and are exact.

Each entity gets a delivery manifest in the bucket (`taxi/_delivery/<entity>.json`), which the Bronze loader checks
the files against: every file present at its size, nothing extra. `--output` gets the corpus manifest the harness
reads. A re-run resumes: files already there at the right size are kept. `--delete` removes everything under
`taxi/` again (`olf infra destroy` refuses non-empty buckets).

Credentials come from the environment only (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY): the provider's S3 keys.

    uv run --no-project scripts/stage_parquet_corpus.py --data .tmp/taxi/trips.parquet --target-tb 1 \\
      --bucket <stage bronze bucket> --endpoint-url https://s3.nl-ams.scw.cloud --region nl-ams \\
      --output .tmp/corpus/scaleway.json
"""

from __future__ import annotations

import argparse
import json
import math
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config

SOURCE = "taxi"
DELIVERY = f"{SOURCE}/_delivery"
TRANSFER = TransferConfig(multipart_threshold=256 * 2**20, multipart_chunksize=256 * 2**20, max_concurrency=8)


def client(args: argparse.Namespace):  # noqa: ANN201 - boto3 clients are untyped
    return boto3.client(
        "s3",
        endpoint_url=args.endpoint_url,
        region_name=args.region,
        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 10, "mode": "adaptive"}),
    )


def layout(copies: int, entities: int) -> dict[str, list[str]]:
    """Each entity's file keys: file i goes to entity i mod `entities`."""
    names = [f"trips_{index:02d}" for index in range(entities)]
    keys: dict[str, list[str]] = {name: [] for name in names}
    for index in range(copies):
        name = names[index % entities]
        keys[name].append(f"{SOURCE}/{name}/part-{index:05d}.parquet")
    return keys


def scaled(aggregates: dict, copies: int) -> dict:
    """The seed's totals over `copies` identical files."""
    return {
        "rows": aggregates["rows"] * copies,
        "total_amount_sum": aggregates["total_amount_sum"] * copies,
        "trip_distance_sum": aggregates["trip_distance_sum"] * copies,
        "by_payment_type": {
            key: {"rows": value["rows"] * copies, "total_amount_sum": value["total_amount_sum"] * copies}
            for key, value in aggregates["by_payment_type"].items()
        },
    }


def listed(s3, bucket: str, prefix: str, *, floe_state: bool = False) -> dict[str, int]:
    """The delivered files under `prefix`, by size. Floe keeps its load state under `<entity>/.floe/` once Silver
    has read an entity: that is the platform's, not part of the delivery, so it is left out unless `floe_state`."""
    sizes: dict[str, int] = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            if floe_state or "/.floe/" not in item["Key"]:
                sizes[item["Key"]] = item["Size"]
    return sizes


def stage(args: argparse.Namespace) -> None:
    seed = json.loads((args.manifest or args.data.with_suffix(".json")).read_text(encoding="utf-8"))
    seed_bytes = args.data.stat().st_size
    if seed_bytes != seed["file_bytes"]:
        raise SystemExit(f"{args.data} is {seed_bytes} bytes, its manifest says {seed['file_bytes']}")
    copies = args.copies or math.ceil(args.target_tb * 1e12 / seed_bytes)
    if copies < args.entities:
        raise SystemExit(f"{copies} files cannot fill {args.entities} entities")
    keys = layout(copies, args.entities)
    every = sorted(key for group in keys.values() for key in group)
    s3 = client(args)
    started = time.monotonic()
    present = listed(s3, args.bucket, f"{SOURCE}/trips_")
    first = every[0]
    if present.get(first) != seed_bytes:
        print(f"uploading the seed, {seed_bytes / 1e9:.2f} GB -> s3://{args.bucket}/{first}", flush=True)
        s3.upload_file(str(args.data), args.bucket, first, Config=TRANSFER)
    uploaded = time.monotonic()
    todo = [key for key in every[1:] if present.get(key) != seed_bytes]
    print(f"copying {len(todo)} of {copies - 1} files server-side, {args.concurrency} at a time", flush=True)
    done = 0
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        futures = [
            pool.submit(s3.copy, {"Bucket": args.bucket, "Key": first}, args.bucket, key, Config=TRANSFER)
            for key in todo
        ]
        for future in as_completed(futures):
            future.result()
            done += 1
            if done % 50 == 0 or done == len(todo):
                rate = done * seed_bytes / 1e9 / max(time.monotonic() - uploaded, 1)
                print(f"  {done}/{len(todo)} files, {rate:.2f} GB/s", flush=True)
    copied = time.monotonic()

    sizes = listed(s3, args.bucket, f"{SOURCE}/trips_")
    wrong = [key for key in every if sizes.get(key) != seed_bytes]
    extra = sorted(set(sizes) - set(every))
    if wrong or extra:
        raise SystemExit(f"the drop does not match: {len(wrong)} missing or wrong-sized, {len(extra)} unexpected")

    entities = {}
    for name, group in keys.items():
        delivery = {
            "prefix": f"{SOURCE}/{name}/",
            "files": len(group),
            "file_bytes": seed_bytes,
            "rows": seed["aggregates"]["rows"] * len(group),
            "keys": group,
        }
        body = json.dumps(delivery, indent=2, sort_keys=True) + "\n"
        s3.put_object(
            Bucket=args.bucket, Key=f"{DELIVERY}/{name}.json", Body=body.encode(), ContentType="application/json"
        )
        entities[name] = {key: delivery[key] for key in ("prefix", "files", "rows")}
    corpus = {
        "source": seed["source"],
        "seed": {key: seed[key] for key in ("file", "file_bytes", "sha256", "row_groups", "compression")},
        "columns": seed["columns"],
        "bucket": args.bucket,
        "files": copies,
        "file_bytes": seed_bytes,
        "corpus_bytes": seed_bytes * copies,
        "entities": entities,
        "aggregates": scaled(seed["aggregates"], copies),
        "staging": {
            "endpoint_url": args.endpoint_url,
            "region": args.region,
            "upload_seconds": round(uploaded - started, 1),
            "copy_seconds": round(copied - uploaded, 1),
            "copy_bytes_per_second": round(len(todo) * seed_bytes / max(copied - uploaded, 1e-9)),
            "concurrency": args.concurrency,
        },
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(corpus, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(
        f"{copies} files over {args.entities} entities, {seed_bytes * copies / 1e12:.3f} TB,"
        f" {corpus['aggregates']['rows']:,} rows -> {args.output}"
    )


def delete(args: argparse.Namespace) -> None:
    s3 = client(args)
    keys = sorted(listed(s3, args.bucket, f"{SOURCE}/", floe_state=True))
    for start in range(0, len(keys), 1000):
        batch = keys[start : start + 1000]
        s3.delete_objects(Bucket=args.bucket, Delete={"Objects": [{"Key": key} for key in batch], "Quiet": True})
    print(f"deleted {len(keys)} objects under s3://{args.bucket}/{SOURCE}/", file=sys.stderr)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--bucket", required=True, help="The stage's Bronze bucket.")
    parser.add_argument("--endpoint-url", required=True, help="The provider's S3 endpoint for that bucket's region.")
    parser.add_argument("--region", required=True)
    parser.add_argument("--delete", action="store_true", help=f"Remove everything under {SOURCE}/ instead.")
    parser.add_argument("--data", type=Path, help="The seed file from prepare_taxi_parquet.py.")
    parser.add_argument("--manifest", type=Path, help="The seed's manifest; defaults to --data with .json.")
    parser.add_argument("--target-tb", type=float, default=1.0, help="Corpus size, in TB (10^12 bytes).")
    parser.add_argument("--copies", type=int, default=0, help="Number of files, instead of --target-tb.")
    parser.add_argument("--entities", type=int, default=4, help="Silver entities the files are dealt over.")
    parser.add_argument("--concurrency", type=int, default=16, help="Server-side copies in flight.")
    parser.add_argument("--output", type=Path, help="Where to write the corpus manifest.")
    args = parser.parse_args()
    if args.delete:
        delete(args)
        return
    if args.data is None or args.output is None:
        parser.error("--data and --output are required unless --delete")
    if args.entities < 1:
        parser.error("--entities must be at least 1")
    stage(args)


if __name__ == "__main__":
    main()
