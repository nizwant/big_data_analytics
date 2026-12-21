"""Sends the seeded stage data (deploy/seed_dev_from_stage.sh) into the replay_* Kafka topics.

Run through deploy/replay_to_kafka.sh, inside the Docker network. The records go out hour by hour in the
order the live system would have received them: mirror logs and downloads by arrival_ts, GitHub events by
fetched_ts, so late events stay as late as they were. The three topics move forward together, one hour of
data every --hour-sleep seconds. Messages are Avro with the schema registry, keyed as the live topics are.
"""

import argparse
import glob
import io
import json
import struct
import time
import urllib.request
from collections import defaultdict

import fastavro
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from confluent_kafka import Producer

HOUR_MS = 3_600_000
# zone in the cache: topic, key field, field that says when the record arrived
STREAMS = {
    "clean/cran_mirror_logs": ("cran_mirror_logs_clean", None, "arrival_ts"),
    "clean/cran_mirror_package_downloads": ("cran_mirror_package_downloads", "package_name", "arrival_ts"),
    "clean/github_repo_updates": ("github_repo_updates_clean", "repo_name", "fetched_ts"),
}


def encoder(registry: str, schema_dir: str, base_topic: str, topic: str):
    """Registers the topic's schema and returns a function that turns a record into a message value."""
    with open(f"{schema_dir}/{base_topic}.avsc") as f:
        text = f.read()
    request = urllib.request.Request(
        f"{registry}/subjects/{topic}-value/versions", data=json.dumps({"schema": text}).encode(),
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"})
    with urllib.request.urlopen(request, timeout=30) as response:
        schema_id = json.load(response)["id"]
    schema = fastavro.parse_schema(json.loads(text))
    header = b"\x00" + struct.pack(">I", schema_id)

    def encode(record):
        buffer = io.BytesIO()
        buffer.write(header)
        fastavro.schemaless_writer(buffer, schema, record)
        return buffer.getvalue()

    return encode


def read_millis(path: str) -> list[dict]:
    """The rows of a Parquet file, timestamps as milliseconds since the epoch."""
    table = pq.ParquetFile(path).read()
    for i, field in enumerate(table.schema):
        if pa.types.is_timestamp(field.type):
            millis = pc.cast(table.column(i), pa.timestamp("ms"), safe=False).cast(pa.int64())
            table = table.set_column(i, field.name, millis)
    return table.to_pylist()


def hourly_files(cache: str, zone: str) -> dict[str, list[str]]:
    files = defaultdict(list)
    for path in glob.glob(f"{cache}/{zone}/dt=*/hr=*/*"):  # Flink's own files have no extension
        parts = path.split("/")
        files[f"{parts[-3][3:]} {parts[-2][3:]}"].append(path)
    return files


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", default="/cache")
    parser.add_argument("--schemas", default="/schemas")
    parser.add_argument("--prefix", default="replay_")
    parser.add_argument("--hour-sleep", type=float, default=1.0, help="seconds per hour of data (0: flat out)")
    parser.add_argument("--hours", type=int, default=0, help="stop after this many hours of data (0: all)")
    parser.add_argument("--bootstrap", default="kafka:19092")
    parser.add_argument("--registry", default="http://schema-registry:8081")
    args = parser.parse_args()

    encoders = {zone: encoder(args.registry, args.schemas, topic, args.prefix + topic)
                for zone, (topic, _, _) in STREAMS.items()}
    producer = Producer({"bootstrap.servers": args.bootstrap, "acks": "all", "enable.idempotence": True,
                         "linger.ms": 50, "compression.type": "lz4"})

    # CRAN files are partitioned by event time, hour by hour; GitHub has to be sliced by fetch time.
    log_files = hourly_files(args.cache, "clean/cran_mirror_logs")
    download_files = hourly_files(args.cache, "clean/cran_mirror_package_downloads")
    github = []
    for paths in hourly_files(args.cache, "clean/github_repo_updates").values():
        for path in paths:
            github.extend(read_millis(path))
    github_by_hour = defaultdict(list)
    for record in github:
        github_by_hour[record["fetched_ts"] // HOUR_MS].append(record)

    hours = sorted(set(log_files) | set(download_files))
    if not hours:
        raise SystemExit(f"No Parquet files under {args.cache}: run deploy/seed_dev_from_stage.sh first")
    if args.hours:
        hours = hours[:args.hours]
    sent = defaultdict(int)
    github_cursor = None
    for number, hour in enumerate(hours, 1):
        started = time.monotonic()
        epoch_hour = int(time.mktime(time.strptime(hour, "%Y-%m-%d %H")) - time.timezone) // 3600
        batch = []
        for zone, files in (("clean/cran_mirror_logs", log_files),
                            ("clean/cran_mirror_package_downloads", download_files)):
            for path in files.get(hour, []):
                batch.extend((r["arrival_ts"], zone, r) for r in read_millis(path))
        # Everything fetched since the last hour that was sent.
        first = epoch_hour if github_cursor is None else github_cursor + 1
        for h in range(first, epoch_hour + 1):
            batch.extend((r["fetched_ts"], "clean/github_repo_updates", r) for r in github_by_hour.get(h, []))
        github_cursor = epoch_hour
        batch.sort(key=lambda item: item[0])

        for _, zone, record in batch:
            topic, key, _ = STREAMS[zone]
            while True:
                try:
                    producer.produce(args.prefix + topic, value=encoders[zone](record),
                                     key=record[key].encode() if key else None)
                    break
                except BufferError:
                    producer.poll(0.5)
            sent[topic] += 1
        if producer.flush(120):
            raise SystemExit("Kafka did not accept all messages")
        if number % 24 == 0 or number == len(hours):
            print(f"{number}/{len(hours)} hours, up to {hour}: " +
                  ", ".join(f"{t} {n}" for t, n in sorted(sent.items())), flush=True)
        time.sleep(max(0.0, args.hour_sleep - (time.monotonic() - started)))


if __name__ == "__main__":
    main()
