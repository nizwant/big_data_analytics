"""Unit tests of compaction.py against an in-memory file system (no Spark, no HDFS).

Run: cd src/spark && python -m pytest
"""

import json
from datetime import datetime, timedelta, timezone

import pytest

import compaction
from compaction import Entry

ROOT = "hdfs://nn/data"
NOW = datetime(2026, 12, 13, 12, 30, tzinfo=timezone.utc)
MIN_AGE = timedelta(hours=2)
TEXT = "raw/cran_mirror_logs"
PARQUET = "clean/cran_mirror_logs"


class Crash(Exception):
    """Stands in for the job being killed in the middle of a file-system operation."""


class FakeFS:
    """Files and directories in dicts, with HDFS's semantics for the operations compaction.py uses.
    crash_at=k raises Crash at the k-th changing operation (mkdirs, write, concat, rename, delete)."""

    def __init__(self, crash_at=None):
        self.files = {}  # path -> (bytes, mtime_ms)
        self.dirs = set()
        self.ops = 0
        self.crash_at = crash_at

    def _change(self):
        self.ops += 1
        if self.crash_at is not None and self.ops == self.crash_at:
            raise Crash(f"crash at operation {self.ops}")

    def _parents(self, path):
        parts = path.split("/")
        for i in range(4, len(parts)):  # "hdfs:", "", "nn", "data", ...
            self.dirs.add("/".join(parts[:i]))

    def add(self, path, data, mtime=0):
        self._parents(path)
        self.files[path] = (data, mtime)

    def list_dir(self, path):
        entries = [Entry(p.rsplit("/", 1)[1], False, len(d), m) for p, (d, m) in self.files.items()
                   if p.rsplit("/", 1)[0] == path]
        entries += [Entry(d.rsplit("/", 1)[1], True) for d in self.dirs if d.rsplit("/", 1)[0] == path]
        return entries

    def exists(self, path):
        return path in self.files or path in self.dirs

    def mkdirs(self, path):
        self._change()
        self._parents(path + "/x")

    def rename(self, src, dst):
        self._change()
        if src not in self.files or self.exists(dst) or dst.rsplit("/", 1)[0] not in self.dirs:
            raise IOError(f"rename {src} -> {dst} failed")
        self.files[dst] = self.files.pop(src)

    def delete(self, path, recursive=False):
        self._change()
        if path in self.files:
            del self.files[path]
            return True
        if path in self.dirs:
            below = [p for p in list(self.files) + list(self.dirs) if p.startswith(path + "/")]
            if below and not recursive:
                raise IOError(f"{path} is not empty")
            for p in below:
                self.files.pop(p, None)
                self.dirs.discard(p)
            self.dirs.discard(path)
            return True
        return False

    def length(self, path):
        return len(self.files[path][0])

    def read_text(self, path):
        return self.files[path][0].decode()

    def write_text(self, path, text):
        self._change()
        if path in self.files:
            raise FileExistsError(path)
        self.add(path, text.encode())

    def concat(self, sources, dst):
        self._change()
        if dst in self.files:
            raise FileExistsError(dst)
        data = b"".join(self.files[s][0] for s in sources)
        self.add(dst, data)
        return len(data)

    def visible(self, directory):
        return sorted(e.name for e in self.list_dir(directory) if not e.is_dir and not compaction.hidden(e.name))


def fake_parquet_stager(fs):
    """Stands in for Spark: one staged file per partition holding the sources' bytes, in order."""

    def stage(zone_root, partitions, staging_zone):
        for p in partitions:
            fs.mkdirs(compaction.staging_dir(staging_zone, p))
            fs.concat(p.source_paths, f"{compaction.staging_dir(staging_zone, p)}/part-00000.c000.snappy.parquet")

    return stage


def hour_dir(zone, dt="2026-12-13", hr="09"):
    return f"{ROOT}/{zone}/dt={dt}/hr={hr}"


def flink_files(fs, zone, n=3, dt="2026-12-13", hr="09"):
    """n finalized Flink files (written oldest first) plus an in-progress one; returns their joined bytes."""
    d = hour_dir(zone, dt, hr)
    data = b""
    for i in range(n):
        line = f"{dt} {hr} line {i}\n".encode()
        fs.add(f"{d}/part-uuid-0-{n - i}", line, mtime=1000 + i)  # names out of order on purpose
        data += line
    fs.add(f"{d}/.part-uuid-0-{n + 1}.inprogress.abc", b"partial")
    return data


def run(fs, zones=(TEXT,), run_id="R1", now=NOW, dry_run=False):
    logs = []
    results = compaction.run(fs, ROOT, list(zones), now, MIN_AGE, fake_parquet_stager(fs), logs.append,
                             run_id, dry_run=dry_run)
    return results, logs


def test_eligible_partitions_filters_and_orders():
    fs = FakeFS()
    flink_files(fs, TEXT, hr="09")
    flink_files(fs, TEXT, hr="11")  # ends 12:00, younger than 2 h at 12:30
    flink_files(fs, TEXT, n=1, hr="08")  # one file: nothing to merge
    flink_files(fs, TEXT, dt="2026-12-12", hr="23")
    fs.add(f"{ROOT}/{TEXT}/dt=2026-12-13/hr=07/_SUCCESS", b"")
    fs.add(f"{ROOT}/{TEXT}/dt=2026-12-13/hr=07/part-a", b"a\n")
    fs.add(f"{ROOT}/{TEXT}/_temporary/0/part-x", b"x\n")
    fs.add(f"{ROOT}/{TEXT}/dt=2026-12-13/notanhour/part-y", b"y\n")

    parts = compaction.eligible_partitions(fs, f"{ROOT}/{TEXT}", NOW, MIN_AGE)

    assert [(p.dt, p.hr) for p in parts] == [("2026-12-12", "23"), ("2026-12-13", "09")]
    assert [f.name for f in parts[1].files] == ["part-uuid-0-3", "part-uuid-0-2", "part-uuid-0-1"]  # by mtime


def test_text_zone_is_joined_byte_for_byte():
    fs = FakeFS()
    data = flink_files(fs, TEXT)
    (result,), _ = run(fs)

    d = hour_dir(TEXT)
    assert fs.visible(d) == ["compacted-R1-0.txt"]
    assert fs.files[f"{d}/compacted-R1-0.txt"][0] == data
    assert f"{d}/.part-uuid-0-4.inprogress.abc" in fs.files  # Flink's open file is not touched
    assert (result.partitions, result.files_before, result.files_after, result.skipped) == (1, 3, 1, 0)
    assert result.bytes == len(data)
    # Nothing left behind: no lock, journal or staging file, and no directory of the run.
    assert not [p for p in fs.files if "/.compaction/" in p]
    assert not [d for d in fs.dirs if "/.compaction/staging/" in d]


def test_parquet_zone_moves_the_staged_file():
    fs = FakeFS()
    data = flink_files(fs, PARQUET)
    run(fs, zones=(PARQUET,))

    d = hour_dir(PARQUET)
    assert fs.visible(d) == ["compacted-R1-0.snappy.parquet"]
    assert fs.files[f"{d}/compacted-R1-0.snappy.parquet"][0] == data


def test_late_file_is_merged_on_the_next_run():
    fs = FakeFS()
    data = flink_files(fs, TEXT)
    run(fs, run_id="R1")
    d = hour_dir(TEXT)
    fs.add(f"{d}/part-late-0-0", b"late\n", mtime=5000)

    (result,), _ = run(fs, run_id="R2")

    assert fs.visible(d) == ["compacted-R2-0.txt"]
    assert fs.files[f"{d}/compacted-R2-0.txt"][0] == data + b"late\n"
    assert result.files_before == 2


def test_file_arriving_during_a_run_is_kept_for_the_next():
    """Flink may finalize a file in the partition between the listing and the swap: it is not merged,
    not deleted, and the next run merges it."""
    fs = FakeFS()
    data = flink_files(fs, PARQUET)
    d = hour_dir(PARQUET)
    stage = fake_parquet_stager(fs)

    def stage_while_flink_writes(zone_root, partitions, staging_zone):
        stage(zone_root, partitions, staging_zone)
        fs.add(f"{d}/part-uuid-1-0", b"arrived\n", mtime=9000)

    compaction.run(fs, ROOT, [PARQUET], NOW, MIN_AGE, stage_while_flink_writes, lambda m: None, "R1")
    assert fs.visible(d) == ["compacted-R1-0.snappy.parquet", "part-uuid-1-0"]
    assert fs.files[f"{d}/compacted-R1-0.snappy.parquet"][0] == data

    run(fs, zones=(PARQUET,), run_id="R2")
    assert fs.visible(d) == ["compacted-R2-0.snappy.parquet"]
    assert fs.files[f"{d}/compacted-R2-0.snappy.parquet"][0] == data + b"arrived\n"


def test_compacted_partition_is_left_alone():
    fs = FakeFS()
    flink_files(fs, TEXT)
    run(fs, run_id="R1")
    (result,), _ = run(fs, run_id="R2")
    assert result.partitions == 0
    assert fs.visible(hour_dir(TEXT)) == ["compacted-R1-0.txt"]


def test_dry_run_changes_nothing():
    fs = FakeFS()
    flink_files(fs, TEXT)
    before = dict(fs.files)
    (result,), _ = run(fs, dry_run=True)
    assert fs.files == before and fs.ops == 0
    assert (result.partitions, result.files_before, result.files_after) == (1, 3, 1)


def test_unknown_zone_is_refused():
    with pytest.raises(compaction.CompactionError):
        run(FakeFS(), zones=("raw/nope",))


def test_lock_keeps_a_second_run_out():
    fs = FakeFS()
    flink_files(fs, TEXT)
    compaction.acquire_lock(fs, ROOT, "OTHER", NOW)
    with pytest.raises(compaction.LockHeld, match="OTHER"):
        run(fs)
    assert len(fs.visible(hour_dir(TEXT))) == 3  # nothing merged
    # A run never removes a lock it does not hold.
    compaction.release_lock(fs, ROOT, "R1")
    assert fs.exists(compaction.work_paths(ROOT)["lock"])


def test_missing_staged_file_keeps_the_sources():
    fs = FakeFS()
    flink_files(fs, TEXT)
    d = hour_dir(TEXT)
    entry = {"dir": d, "sources": fs.visible(d), "moves": [[f"{ROOT}/.compaction/staging/gone", f"{d}/compacted-X-0.txt"]]}
    logs = []
    assert compaction.apply_entry(fs, entry, logs.append) is False
    assert len(fs.visible(d)) == 3 and logs


def test_partition_without_staged_file_is_kept():
    fs = FakeFS()
    flink_files(fs, PARQUET)
    logs = []
    (result,) = compaction.run(fs, ROOT, [PARQUET], NOW, MIN_AGE, lambda *a: None, logs.append, "R1")
    assert len(fs.visible(hour_dir(PARQUET))) == 3
    assert (result.partitions, result.skipped) == (0, 1)
    assert "nothing staged" in logs[0]


def two_zones_three_hours():
    fs = FakeFS()
    expected = {}
    for zone in (TEXT, PARQUET):
        for hr in ("07", "08", "09"):
            expected[hour_dir(zone, hr=hr)] = flink_files(fs, zone, n=3, hr=hr)
    return fs, expected


def changing_ops_of_a_clean_run():
    fs, _ = two_zones_three_hours()
    run(fs, zones=(TEXT, PARQUET))
    return fs.ops


@pytest.mark.parametrize("crash_at", range(1, changing_ops_of_a_clean_run() + 1))
def test_a_run_killed_at_any_step_is_finished_by_the_next(crash_at):
    """Kill the run at every changing operation in turn. Then the operator removes the lock (a killed run
    cannot), and the next run must leave each hour with its data exactly once and no work files."""
    fs, expected = two_zones_three_hours()
    fs.crash_at = crash_at
    with pytest.raises(Crash):
        run(fs, zones=(TEXT, PARQUET), run_id="R1")
    fs.crash_at = None
    # At no point may data be missing or doubled for a reader that lists the partition (between the
    # rename and the deletes it is doubled for a moment, which the job's docstring warns about).
    lock = compaction.work_paths(ROOT)["lock"]
    if fs.exists(lock):
        fs.delete(lock)

    run(fs, zones=(TEXT, PARQUET), run_id="R2")

    for d, data in expected.items():
        names = fs.visible(d)
        assert len(names) == 1 and names[0].startswith("compacted-"), (d, names)
        assert fs.files[f"{d}/{names[0]}"][0] == data
    assert not [p for p in fs.files if "/.compaction/" in p]


def test_killed_run_state_is_never_lossy():
    """Right after a kill at any step, every source byte is still in the partition or in the journal's
    staged file, so the recovery has what it needs."""
    for crash_at in range(1, changing_ops_of_a_clean_run() + 1):
        fs, expected = two_zones_three_hours()
        fs.crash_at = crash_at
        with pytest.raises(Crash):
            run(fs, zones=(TEXT, PARQUET), run_id="R1")
        journals = {}
        jdir = compaction.work_paths(ROOT)["journal"]
        for e in fs.list_dir(jdir):
            if not e.name.endswith(".tmp"):
                for entry in json.loads(fs.read_text(f"{jdir}/{e.name}"))["entries"]:
                    journals[entry["dir"]] = entry
        for d, data in expected.items():
            if d in journals:
                staged, target = journals[d]["moves"][0]
                held = fs.files.get(target, fs.files.get(staged, (b"",)))[0]
                assert held == data, (crash_at, d)
                if target not in fs.files:  # not swapped yet: every source is still there
                    assert fs.visible(d) == sorted(journals[d]["sources"]), (crash_at, d)
            else:
                # Not in a journal: either untouched sources or an earlier zone's finished swap.
                files = sorted((fs.files[f"{d}/{n}"][1], n) for n in fs.visible(d))
                assert b"".join(fs.files[f"{d}/{n}"][0] for _, n in files) == data, (crash_at, d)
