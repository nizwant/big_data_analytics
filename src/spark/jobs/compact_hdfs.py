"""Compaction of the small files that the Flink jobs write to HDFS: one file per hour partition.

Flink finalizes one file per subtask and hour partition at every checkpoint, about 19,000 files a day
on prod, and every file and block costs NameNode memory. This job merges, in each of the 8 Flink zones
(compaction.ZONES: the raw text, the raw *_bad Parquet and the clean Parquet zones), the finalized
files of every hour partition that ended at least COMPACT_MIN_AGE_HOURS ago into one file named
compacted-<run>-0.snappy.parquet or compacted-<run>-0.txt. The dt=YYYY-MM-DD/hr=HH layout and the
file formats stay the same, so readers need no change. A partition with one file is left alone; one
that received late files after it was compacted is merged again.

- Parquet zones: Spark reads the partitions' files and writes one file per partition to a staging
  directory, with the same columns and physical types (timestamps stay INT96, as Flink writes them).
  Nothing is moved unless the staged rows equal the source rows, per partition and as a multiset.
- Text zones (raw lines): the files are joined end to end on the driver, oldest first, so every line
  stays byte for byte as Flink wrote it. Nothing is moved unless the byte counts are equal.

The swap, its journal, the crash recovery and the lock are in compaction.py, which describes them.
Don't run Spark jobs that read these zones during a compaction: during a partition's swap they can
count the merged file and its sources twice.

Settings (environment):
- COMPACT_ZONES: comma-separated zones (default: all 8), e.g. clean/cran_mirror_logs;
- COMPACT_MIN_AGE_HOURS: hours a partition's hour must have ended before it is merged (default 2);
- COMPACT_DRY_RUN=1: list what would be merged, change nothing;
- HDFS_ROOT as in the other jobs. Work files live in HDFS_ROOT/.compaction (lock, journal, staging).

Run it with: docker compose --profile spark-jobs run --rm spark-compact-hdfs
"""

import os
import sys
import uuid
from datetime import datetime, timedelta, timezone

from py4j.protocol import Py4JJavaError
from pyspark.sql import SparkSession

import compaction

HDFS_ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/data").rstrip("/")
ZONES = [z.strip() for z in os.environ.get("COMPACT_ZONES", ",".join(compaction.ZONES)).split(",") if z.strip()]
MIN_AGE_HOURS = float(os.environ.get("COMPACT_MIN_AGE_HOURS", "2"))
DRY_RUN = os.environ.get("COMPACT_DRY_RUN", "").strip().lower() in ("1", "true", "yes")


class HadoopFileSystem:
    """The file-system operations compaction.py needs, on the Hadoop FileSystem API of the driver's JVM."""

    def __init__(self, spark, root):
        self._jvm = spark._jvm
        self._path = self._jvm.org.apache.hadoop.fs.Path
        self._fs = self._path(root).getFileSystem(spark._jsc.hadoopConfiguration())

    def list_dir(self, path):
        p = self._path(path)
        if not self._fs.exists(p):
            return []
        return [
            compaction.Entry(s.getPath().getName(), s.isDirectory(), s.getLen(), s.getModificationTime())
            for s in self._fs.listStatus(p)
        ]

    def exists(self, path):
        return self._fs.exists(self._path(path))

    def mkdirs(self, path):
        self._fs.mkdirs(self._path(path))

    def rename(self, src, dst):
        # HDFS rename is atomic. It returns false instead of failing, e.g. when dst exists.
        if not self._fs.rename(self._path(src), self._path(dst)):
            raise IOError(f"rename {src} -> {dst} failed")

    def delete(self, path, recursive=False):
        return self._fs.delete(self._path(path), recursive)

    def length(self, path):
        return self._fs.getFileStatus(self._path(path)).getLen()

    def read_text(self, path):
        stream = self._fs.open(self._path(path))
        try:
            return self._jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8")
        finally:
            stream.close()

    def _create(self, path):
        """A new file; FileExistsError if it exists (the NameNode decides, so this is atomic)."""
        try:
            return self._fs.create(self._path(path), False)
        except Py4JJavaError as e:
            if "FileAlreadyExistsException" in str(e.java_exception):
                raise FileExistsError(path) from None
            raise

    def write_text(self, path, text):
        out = self._create(path)
        try:
            out.write(bytearray(text.encode("utf-8")))
        finally:
            out.close()

    def concat(self, sources, dst):
        """Copies the sources into a new file dst, in order. Returns the number of bytes copied."""
        copy = self._jvm.org.apache.commons.io.IOUtils.copyLarge
        out = self._create(dst)
        copied = 0
        try:
            for src in sources:
                stream = self._fs.open(self._path(src))
                try:
                    copied += copy(stream, out)
                finally:
                    stream.close()
        finally:
            out.close()
        return copied


def columns(df):
    return [(f.name, f.dataType) for f in df.schema.fields]


def parquet_stager(spark, log):
    def stage(zone_root, partitions, staging_zone):
        paths = [path for p in partitions for path in p.source_paths]
        # basePath turns dt= and hr= into columns (strings: type inference is off, so "05" stays "05").
        # mergeSchema reads every footer and fails on conflicting types instead of guessing.
        source = spark.read.option("basePath", zone_root).option("mergeSchema", "true").parquet(*paths)
        if source.columns[-2:] != ["dt", "hr"]:
            raise compaction.CompactionError(f"{zone_root}: no dt/hr partition columns in {source.columns}")
        # One task per partition value, so one file per partition. Without dt and hr in the files,
        # as Flink writes them.
        source.repartition("dt", "hr").write.mode("errorifexists").partitionBy("dt", "hr").parquet(staging_zone)

        staged = spark.read.option("basePath", staging_zone).option("mergeSchema", "true").parquet(staging_zone)
        if columns(staged) != columns(source):
            raise compaction.CompactionError(f"{zone_root}: staged columns {columns(staged)} != {columns(source)}")
        rows_in = {(r.dt, r.hr): r["count"] for r in source.groupBy("dt", "hr").count().collect()}
        rows_out = {(r.dt, r.hr): r["count"] for r in staged.groupBy("dt", "hr").count().collect()}
        if rows_in != rows_out:
            diff = {k: (rows_in.get(k), rows_out.get(k)) for k in rows_in.keys() | rows_out.keys()
                    if rows_in.get(k) != rows_out.get(k)}
            raise compaction.CompactionError(f"{zone_root}: rows per partition differ (source, staged): {diff}")
        # Equal counts and every source row present in the staged files (as a multiset, dt and hr
        # included) means the same rows in the same partitions.
        if not source.exceptAll(staged).isEmpty():
            raise compaction.CompactionError(f"{zone_root}: staged files lack some source rows")
        log(f"{zone_root}: staged {sum(rows_in.values())} rows of {len(paths)} files in {len(rows_in)} partitions")

    return stage


def main():
    spark = (
        SparkSession.builder.appName("compact_hdfs")
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        # Flink's Parquet writer stores TIMESTAMP(3) as INT96; keep that physical type.
        .config("spark.sql.parquet.outputTimestampType", "INT96")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )
    # Through log4j rather than print, so the lines also reach the driver log in HDFS.
    logger = spark._jvm.org.apache.logging.log4j.LogManager.getLogger("compact_hdfs")
    log = logger.info
    try:
        now = datetime.now(timezone.utc)
        run_id = compaction.new_run_id(now, uuid.uuid4().hex[:6])
        log(f"run {run_id}{' (dry run)' if DRY_RUN else ''}: zones {ZONES}, hours that ended before "
            f"{now - timedelta(hours=MIN_AGE_HOURS):%Y-%m-%d %H:%M} UTC")
        try:
            results = compaction.run(
                HadoopFileSystem(spark, HDFS_ROOT), HDFS_ROOT, ZONES, now, timedelta(hours=MIN_AGE_HOURS),
                parquet_stager(spark, log), log, run_id, dry_run=DRY_RUN,
            )
        except compaction.LockHeld as e:
            logger.error(str(e))
            return 2
        verb = "would merge" if DRY_RUN else "merged"
        for r in results:
            log(f"{r.zone}: {verb} {r.files_before} files ({r.bytes / 1e6:.1f} MB) in {r.partitions} partitions "
                f"into {r.files_after}" + (f"; {r.skipped} partitions kept as they were" if r.skipped else ""))
        before = sum(r.files_before for r in results)
        after = sum(r.files_after for r in results)
        log(f"run {run_id}: {verb} {before} files into {after}, {before - after} fewer files")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
