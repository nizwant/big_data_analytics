"""Kafka client settings shared by the PyFlink jobs, as pieces of a CREATE TABLE ... WITH (...).

Used only while the table definitions are built in the job's main script, never inside a UDF,
so the module does not have to be shipped to the TaskManagers.

The cluster has one broker in dev and three with the `ha` profile (docker-compose.yml, x-kafka),
where every topic has three replicas and a write needs two of them (min.insync.replicas=2).
The settings below are chosen for that, and are harmless on one node:

- The bootstrap list names every broker (KAFKA_BOOTSTRAP_SERVERS), so a job can start, and
  restart after a failure, while one broker is down; after the first connection the client
  learns all brokers from the cluster itself.
- Producers wait for the in-sync replicas (acks=all) and are idempotent, so the retries that
  follow a leader change neither lose nor reorder records within a partition.
- The sink is at least once. Exactly once would make Flink commit a Kafka transaction at each
  checkpoint (every 60 s), so downstream readers would see data up to a minute late, against the
  5-10 s latency of the speed layer, and they would all have to read with isolation.level=read_committed.
  Duplicates after a restart are removed downstream where it matters (the GitHub job on event.id).
- Small batches are collected for 50 ms and compressed (lz4); this lowers the number of requests
  and the bytes copied to the two followers, for a delay far below the latency target.
"""

import os

LINGER_MS = int(os.environ.get("KAFKA_LINGER_MS", "50"))
BATCH_BYTES = int(os.environ.get("KAFKA_BATCH_BYTES", str(64 * 1024)))
COMPRESSION = os.environ.get("KAFKA_COMPRESSION", "lz4")

_INDENT = "\n            "


def source_options(client_id_prefix: str) -> str:
    """Options for a Kafka source, to follow 'properties.bootstrap.servers' (ends with a comma)."""
    pairs = [
        # Shows up in the broker logs and metrics; Flink appends the subtask number.
        ("properties.client.id.prefix", client_id_prefix),
    ]
    return "".join(f"{_INDENT}'{k}' = '{v}'," for k, v in pairs)


def sink_options(client_id: str) -> str:
    """Options for a Kafka sink, to follow 'properties.bootstrap.servers' (ends with a comma)."""
    pairs = [
        ("sink.delivery-guarantee", "at-least-once"),
        ("properties.client.id", client_id),
        ("properties.acks", "all"),
        ("properties.enable.idempotence", "true"),
        ("properties.compression.type", COMPRESSION),
        ("properties.linger.ms", str(LINGER_MS)),
        ("properties.batch.size", str(BATCH_BYTES)),
    ]
    return "".join(f"{_INDENT}'{k}' = '{v}'," for k, v in pairs)
