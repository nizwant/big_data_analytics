# Filebeat on the CRAN mirror

Ships every line of the mirror's web server access log, unchanged, to the Kafka topic
`cran_mirror_logs` of stage or prod. Flink (`src/pyflink/cran_logs_ingest.py`) parses and validates the
lines there; Filebeat does not parse, filter or enrich anything. Config: [filebeat.yml](filebeat.yml),
pinned to Filebeat **8.19.0** (tested; it is the same file for stage and prod, only the variables differ).

## Before you start

| Check | Why |
|---|---|
| The mirror reaches the VM's Kafka ports: 9092, 9094, 9095 on `KAFKA_EXTERNAL_HOST` (`deploy/prod.env`) | Each broker advertises its own port; the client must reach all three. `nc -vz 10.0.10.110 9092` for each. |
| The log is the Apache *common* log format and its times end in `+0000` | The Flink parser accepts only that. Look at a few lines: `tail -3 <log>`. A local offset (`+0200`) would make every line `unparseable`. |
| The path of the **current** access log | `CRAN_LOG_PATH`, one file; rotated files are not matched on purpose. |
| The stack is up and initialised on the VM (`deploy/up.sh`) | The topic must exist: the broker does not create topics. |
| `deploy/dev_start_logs.sh` (the dev log generator) is not running on stage/prod | Two sources in one topic would mix fake and real lines. |

## Install (Debian/Ubuntu package)

```sh
curl -fsSLO https://artifacts.elastic.co/downloads/beats/filebeat/filebeat-8.19.0-amd64.deb
sudo dpkg -i filebeat-8.19.0-amd64.deb

sudo cp filebeat.yml /etc/filebeat/filebeat.yml        # from this directory
sudo chown root:root /etc/filebeat/filebeat.yml && sudo chmod 600 /etc/filebeat/filebeat.yml

# The two variables (prod; use the stage address for stage):
sudo tee /etc/default/filebeat >/dev/null <<'EOF'
CRAN_LOG_PATH=/var/log/apache2/access.log
KAFKA_HOSTS=10.0.10.110:9092,10.0.10.110:9094,10.0.10.110:9095
EOF
systemctl cat filebeat | grep -i EnvironmentFile       # must name /etc/default/filebeat
```

If the unit has no `EnvironmentFile`, put the two lines in a drop-in
(`sudo systemctl edit filebeat`, section `[Service]`, `Environment=` lines) instead.

Test before starting, with the same variables:

```sh
sudo bash -c 'set -a; . /etc/default/filebeat; set +a; filebeat test config -c /etc/filebeat/filebeat.yml && filebeat test output -c /etc/filebeat/filebeat.yml'
```

`test output` prints one block per broker (`parse host`, `dns lookup`, `dial up`); every `dial up` must say `OK`. Then:

```sh
sudo systemctl enable --now filebeat
sudo journalctl -u filebeat -f          # no ERROR lines; "Non-zero metrics" every 30 s
curl -s localhost:5066/stats | python3 -c 'import sys,json; o=json.load(sys.stdin)["libbeat"]["output"]["events"]; print(o)'
```

Without a package manager on the host, run the same file in Docker (host network, read-only log directory,
persistent state):

```sh
docker run -d --name filebeat --restart unless-stopped --network host --user root \
  -e CRAN_LOG_PATH=/logs/access.log -e KAFKA_HOSTS=10.0.10.110:9092,10.0.10.110:9094,10.0.10.110:9095 \
  -v $PWD/filebeat.yml:/usr/share/filebeat/filebeat.yml:ro -v /var/log/apache2:/logs:ro \
  -v filebeat-data:/usr/share/filebeat/data \
  docker.elastic.co/beats/filebeat:8.19.0 filebeat -e --strict.perms=false
```

## Check on the VM that the lines arrive

```sh
# the newest raw lines
docker compose --env-file deploy/prod.env exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:19092 --topic cran_mirror_logs --max-messages 5
# the whole pipeline: topic offsets, Flink lag and state, HDFS
deploy/inspect.sh --env-file deploy/prod.env
```

The messages must be plain log lines, not JSON. After a few minutes the first files appear under
`/data/raw/cran_mirror_logs` and `/data/clean/cran_mirror_logs`. A large `/data/raw/cran_mirror_logs_bad`
(look at `reject_reason`) means the format check above was skipped.

## What it does with the file

- **First start:** lines already in the file are skipped; only lines written afterwards are shipped
  (`ignore_inactive: since_first_start`). Older logs are loaded by the Spark backfill
  (`src/spark/jobs/backfill_cran_logs.py --input hdfs://…`), not by Filebeat, so nothing is shipped twice.
  To ship the whole current file instead, remove that line (lines older than 7 days are then rejected
  by Flink as `stale_timestamp` and kept in the `_bad` zone).
- **Restart:** it continues from the stored offset (`/var/lib/filebeat`). No line is repeated or skipped.
- **Rotation:** a new `access.log` is read from its first line, also when it appeared while Filebeat was
  stopped. Rotated copies (`access.log.1`, `*.gz`) are not matched.
- **Kafka down:** Filebeat retries without limit and does not advance its offset past an unacknowledged
  line, so the log file is the buffer. If the mirror rotates and deletes the file before Kafka is back,
  the lines in it are lost; keep rotated files long enough to cover an outage, then backfill them.
- **Delivery** is at least once: a line can be sent twice after a crash between the acknowledgement and
  the offset write. The ingest job does not deduplicate log lines (real requests can repeat), so expect
  rare duplicates.
- **Writes:** `required_acks: -1`, the topic has 3 replicas and `min.insync.replicas=2`, so a line is
  acknowledged only once two brokers have it.

## Verified on dev, and what is not

Tested with the Filebeat 8.19.0 image against the dev Kafka (one node), with test lines of known content:

- a file with 5 old lines present before the first start: none shipped;
- 5 lines appended: all 5 arrived, byte for byte (compared with the file; order across the 3 partitions differs);
- a restart: no duplicates;
- a new `access.log` created while Filebeat was stopped: all 3 lines read from the first;
- Flink accepted all of these lines (they reached `cran_mirror_logs_clean`);
- `KAFKA_HOSTS` with one and with several brokers is parsed (`filebeat test output` tries each).

Since 2026-12-06 it runs against the real mirror, whose lines arrive in the expected format.

**Not yet tested:** against the 3-node cluster with a broker down.

## Roll back

`sudo systemctl disable --now filebeat`. Nothing else on the mirror was changed. The offsets stay in
`/var/lib/filebeat`, so starting it again continues where it stopped; remove that directory to forget them
(it then behaves as on the first start, skipping what is already in the file).
