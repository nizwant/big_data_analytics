"""Compaction of the small files that Flink writes to HDFS: what to merge, the swap, and its recovery.

Standard library only. The job compact_hdfs.py passes a file-system object (HadoopFileSystem there,
a fake one in tests/test_compaction.py) and a function that stages the Parquet zones with Spark, so
everything that decides what is deleted is unit-tested without Spark or HDFS.

Flink's filesystem sinks finalize one file per subtask and partition at every checkpoint (60 s), so an
hour partition dt=YYYY-MM-DD/hr=HH holds up to 180 files per CRAN sink. A run merges the finalized
files of each hour into one file and keeps the layout, so readers need no change.

Which files: in every zone, the hour partitions that ended at least `min_age` ago and hold two or more
finalized files. Names starting with a dot or an underscore are never touched: Flink's in-progress
files start with a dot, and Spark hides both. An hour is never closed for good (late events, or a job
catching up after downtime, add files to old hours), so a run merges exactly the files it listed and
deletes exactly those. A file that arrives later stays next to the merged one and is merged on the
next run.

Per zone:
1. stage: write each partition's merged file under .compaction/staging/<run>/ and check it (Parquet:
   the same rows, see compact_hdfs.py; text: the sources joined end to end, so the same bytes);
2. journal: write .compaction/journal/<run>-<zone>.json, the moves and the sources;
3. swap: per partition, rename the staged file into the partition, then delete the sources;
4. delete the journal.
Every step of 3 can be repeated, so a run that dies after 2 is finished by the next run, which replays
the journals before anything else. A lock file keeps two runs apart: both would merge the same files,
and the second swap would leave duplicates. A reader that lists a partition during its swap (a rename
and a few deletes) can see the merged file and its sources at once, so run batch jobs before or after
compaction, not during it.
"""

from __future__ import annotations

import json
import re
import socket
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Callable, Optional, Sequence

# Zones written by the Flink jobs (src/pyflink/), relative to HDFS_ROOT, and their file format.
ZONES = {
    "raw/cran_mirror_logs": "text",
    "raw/cran_mirror_logs_bad": "parquet",
    "clean/cran_mirror_logs": "parquet",
    "clean/cran_mirror_package_downloads": "parquet",
    "raw/github_repo_updates": "text",
    "raw/github_repo_updates_bad": "parquet",
    "clean/github_repo_updates": "parquet",
    "raw/github_repo_list": "text",
}
EXTENSIONS = {"parquet": ".snappy.parquet", "text": ".txt"}
WORK_DIR = ".compaction"
DT_DIR = re.compile(r"^dt=(\d{4}-\d{2}-\d{2})$")
HR_DIR = re.compile(r"^hr=(\d{2})$")


class CompactionError(Exception):
    pass


class LockHeld(CompactionError):
    pass


@dataclass(frozen=True)
class Entry:
    """One directory entry, as the file systems return it."""

    name: str
    is_dir: bool
    length: int = 0
    mtime_ms: int = 0


@dataclass
class Partition:
    path: str  # full path of the hr= directory
    dt: str
    hr: str
    files: list = field(default_factory=list)  # visible Entry objects

    @property
    def hour_end(self) -> datetime:
        start = datetime.strptime(f"{self.dt} {self.hr}", "%Y-%m-%d %H").replace(tzinfo=timezone.utc)
        return start + timedelta(hours=1)

    @property
    def source_paths(self) -> list:
        return [f"{self.path}/{f.name}" for f in self.files]

    @property
    def size(self) -> int:
        return sum(f.length for f in self.files)


@dataclass
class ZoneResult:
    zone: str
    partitions: int = 0
    files_before: int = 0
    files_after: int = 0
    bytes: int = 0
    skipped: int = 0


def hidden(name: str) -> bool:
    return name.startswith((".", "_"))


def new_run_id(now: datetime, suffix: str) -> str:
    return f"{now.astimezone(timezone.utc):%Y%m%dT%H%M%SZ}-{suffix}"


def work_paths(root: str) -> dict:
    base = f"{root}/{WORK_DIR}"
    return {"lock": f"{base}/lock", "journal": f"{base}/journal", "staging": f"{base}/staging"}


def eligible_partitions(fs, zone_root: str, now: datetime, min_age: timedelta) -> list:
    """Partitions of a zone that are old enough and hold at least two visible files, oldest first."""
    result = []
    for dt_entry in sorted(fs.list_dir(zone_root), key=lambda e: e.name):
        dt_match = DT_DIR.match(dt_entry.name)
        if not dt_entry.is_dir or not dt_match:
            continue
        for hr_entry in sorted(fs.list_dir(f"{zone_root}/{dt_entry.name}"), key=lambda e: e.name):
            hr_match = HR_DIR.match(hr_entry.name)
            if not hr_entry.is_dir or not hr_match:
                continue
            p = Partition(f"{zone_root}/{dt_entry.name}/{hr_entry.name}", dt_match.group(1), hr_match.group(1))
            if p.hour_end + min_age > now:
                continue
            p.files = sorted(
                (e for e in fs.list_dir(p.path) if not e.is_dir and not hidden(e.name)),
                key=lambda e: (e.mtime_ms, e.name),
            )
            if len(p.files) >= 2:
                result.append(p)
    return result


def staging_dir(staging_zone: str, p: Partition) -> str:
    return f"{staging_zone}/dt={p.dt}/hr={p.hr}"


def stage_text(fs, partitions: Sequence[Partition], staging_zone: str) -> None:
    """Joins each partition's files end to end, oldest first (each Flink file ends with a newline)."""
    for p in partitions:
        out = f"{staging_dir(staging_zone, p)}/merged"
        fs.mkdirs(staging_dir(staging_zone, p))
        written = fs.concat(p.source_paths, out)
        if written != p.size or fs.length(out) != p.size:
            raise CompactionError(f"{p.path}: staged {fs.length(out)} bytes ({written} copied), sources {p.size}")


def plan_moves(fs, partitions: Sequence[Partition], staging_zone: str, run_id: str, kind: str, log) -> list:
    """Journal entries: per partition, staged file -> compacted-<run>-<i><ext> in the partition, and the sources."""
    entries = []
    for p in partitions:
        staged = sorted(
            e.name for e in fs.list_dir(staging_dir(staging_zone, p)) if not e.is_dir and not hidden(e.name)
        )
        if not staged:
            # Spark writes no file for a partition without rows; keep the sources rather than guess.
            log(f"{p.path}: nothing staged, {len(p.files)} files kept")
            continue
        moves = [
            [f"{staging_dir(staging_zone, p)}/{name}", f"{p.path}/compacted-{run_id}-{i}{EXTENSIONS[kind]}"]
            for i, name in enumerate(staged)
        ]
        entries.append({"dir": p.path, "sources": [f.name for f in p.files], "moves": moves})
    return entries


def apply_entry(fs, entry: dict, log) -> bool:
    """Moves the staged files into the partition, then deletes the sources. Repeatable: a recovery
    replays it after a crash at any point. False when a staged file is gone and its target missing
    (only possible if someone removed it): the sources are then kept."""
    for staged, target in entry["moves"]:
        if fs.exists(target):
            continue
        if not fs.exists(staged):
            log(f"{entry['dir']}: neither {staged} nor {target} exists; sources kept")
            return False
        fs.rename(staged, target)
    for name in entry["sources"]:
        fs.delete(f"{entry['dir']}/{name}")
    return True


def write_journal(fs, path: str, journal: dict) -> None:
    """Written under .tmp and renamed, so a journal is either complete or ignored."""
    fs.write_text(f"{path}.tmp", json.dumps(journal, indent=1))
    fs.rename(f"{path}.tmp", path)


def recover(fs, root: str, log) -> int:
    """Finishes the swaps of runs that died, then removes their staging files. Needs the lock."""
    paths = work_paths(root)
    replayed = 0
    for e in sorted(fs.list_dir(paths["journal"]), key=lambda e: e.name):
        path = f"{paths['journal']}/{e.name}"
        if e.name.endswith(".tmp"):
            fs.delete(path)  # incomplete journal: its swap never started
            continue
        journal = json.loads(fs.read_text(path))
        log(f"recovering run {journal['run_id']}, zone {journal['zone']}: {len(journal['entries'])} partitions")
        for entry in journal["entries"]:
            apply_entry(fs, entry, log)
        fs.delete(path)
        replayed += 1
    fs.delete(paths["staging"], recursive=True)
    return replayed


def acquire_lock(fs, root: str, run_id: str, now: datetime) -> None:
    path = work_paths(root)["lock"]
    fs.mkdirs(path.rsplit("/", 1)[0])
    info = {"run_id": run_id, "started": now.isoformat(), "host": socket.gethostname()}
    try:
        fs.write_text(path, json.dumps(info))
    except FileExistsError:
        held = fs.read_text(path) if fs.exists(path) else "?"
        raise LockHeld(
            f"another compaction holds {path}: {held}. If no run is active (it was killed), delete the file "
            f"and run again: the next run finishes the swaps of the killed one."
        ) from None


def release_lock(fs, root: str, run_id: str) -> None:
    path = work_paths(root)["lock"]
    if fs.exists(path) and json.loads(fs.read_text(path)).get("run_id") == run_id:
        fs.delete(path)


def compact_zone(
    fs,
    root: str,
    zone: str,
    run_id: str,
    now: datetime,
    min_age: timedelta,
    stage_parquet: Optional[Callable],
    log,
    dry_run: bool = False,
) -> ZoneResult:
    kind = ZONES[zone]
    zone_root = f"{root}/{zone}"
    result = ZoneResult(zone)
    partitions = eligible_partitions(fs, zone_root, now, min_age)
    if dry_run or not partitions:
        result.partitions = len(partitions)
        result.files_before = sum(len(p.files) for p in partitions)
        result.files_after = len(partitions)
        result.bytes = sum(p.size for p in partitions)
        return result

    paths = work_paths(root)
    staging_zone = f"{paths['staging']}/{run_id}/{zone}"
    if kind == "text":
        stage_text(fs, partitions, staging_zone)
    else:
        stage_parquet(zone_root, partitions, staging_zone)
    entries = plan_moves(fs, partitions, staging_zone, run_id, kind, log)

    journal_path = f"{paths['journal']}/{run_id}-{zone.replace('/', '_')}.json"
    fs.mkdirs(paths["journal"])
    write_journal(fs, journal_path, {"run_id": run_id, "zone": zone, "entries": entries})
    by_dir = {p.path: p for p in partitions}
    for entry in entries:
        if apply_entry(fs, entry, log):
            result.partitions += 1
            result.files_before += len(entry["sources"])
            result.files_after += len(entry["moves"])
            result.bytes += by_dir[entry["dir"]].size
    fs.delete(journal_path)
    fs.delete(staging_zone, recursive=True)
    result.skipped = len(partitions) - result.partitions
    return result


def run(
    fs,
    root: str,
    zones: Sequence[str],
    now: datetime,
    min_age: timedelta,
    stage_parquet: Optional[Callable],
    log,
    run_id: str,
    dry_run: bool = False,
) -> list:
    """One compaction run over the given zones. Returns a ZoneResult per zone."""
    unknown = [z for z in zones if z not in ZONES]
    if unknown:
        raise CompactionError(f"unknown zones {unknown}; known: {sorted(ZONES)}")
    if dry_run:
        pending = [e.name for e in fs.list_dir(work_paths(root)["journal"]) if not e.name.endswith(".tmp")]
        if pending:
            log(f"dry run: {len(pending)} journals of killed runs would be replayed first: {pending}")
        return [compact_zone(fs, root, z, run_id, now, min_age, stage_parquet, log, dry_run=True) for z in zones]

    acquire_lock(fs, root, run_id, now)
    try:
        replayed = recover(fs, root, log)
        if replayed:
            log(f"replayed {replayed} journals of killed runs")
        results = [compact_zone(fs, root, z, run_id, now, min_age, stage_parquet, log) for z in zones]
        fs.delete(f"{work_paths(root)['staging']}/{run_id}", recursive=True)
        return results
    finally:
        release_lock(fs, root, run_id)
