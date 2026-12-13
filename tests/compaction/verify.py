"""Compares a local copy of an HDFS test root before and after compaction, independently of the job's checks.

    python tests/compaction/verify.py BEFORE_DIR AFTER_DIR MTIMES_FILE HDFS_TEST_ROOT

BEFORE_DIR and AFTER_DIR hold the zones (raw/..., clean/...) as `hdfs dfs -get` wrote them. MTIMES_FILE has one
line per file of the text zones before the run: "<hdfs dir> <mtime ms> <bytes> <name>" (run_test.sh writes it),
because the job joins text files oldest first. Per partition it checks that:
- hidden files (Flink's in-progress files) are byte for byte unchanged;
- a partition that had one visible file still has it, unchanged;
- otherwise there is exactly one compacted-* file, and
  - text: it is the sources joined in (mtime, name) order;
  - Parquet: same Arrow schema, same physical types (INT96 timestamps), and the same rows as a multiset.
Needs pyarrow and pandas (tests/e2e/requirements.txt). Exit code 1 on any difference.
"""

import os
import sys
from collections import defaultdict

import pandas as pd
import pyarrow.parquet as pq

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


def hidden(name):
    return name.startswith((".", "_"))


def partitions(root, zone):
    base = os.path.join(root, zone)
    if not os.path.isdir(base):
        return {}
    return {
        f"{dt}/{hr}": os.path.join(base, dt, hr)
        for dt in sorted(os.listdir(base)) if dt.startswith("dt=")
        for hr in sorted(os.listdir(os.path.join(base, dt))) if hr.startswith("hr=")
    }


def read(path):
    with open(path, "rb") as f:
        return f.read()


def rows(paths):
    df = pd.concat([pq.read_table(p).to_pandas() for p in paths], ignore_index=True)
    # Lists (GitHub packages) as tuples, so rows can be sorted and compared.
    df = df.map(lambda v: tuple(v) if hasattr(v, "__len__") and not isinstance(v, (str, bytes)) else v)
    return df.sort_values(list(df.columns), na_position="first").reset_index(drop=True)


def physical(path):
    return [(c.name, c.physical_type, c.logical_type.type) for c in pq.ParquetFile(path).schema]


def compare_partition(zone, key, db, da, mtime, problems, totals):
    hidden_before = sorted(n for n in os.listdir(db) if hidden(n))
    hidden_after = sorted(n for n in os.listdir(da) if hidden(n))
    if hidden_before != hidden_after or any(read(f"{db}/{n}") != read(f"{da}/{n}") for n in hidden_before):
        problems.append(f"{zone}/{key}: hidden files changed")
    before = sorted(n for n in os.listdir(db) if not hidden(n))
    after = sorted(n for n in os.listdir(da) if not hidden(n))
    totals[0] += len(before)
    totals[1] += len(after)
    if len(before) == 1:
        if after != before or read(f"{db}/{before[0]}") != read(f"{da}/{after[0]}"):
            problems.append(f"{zone}/{key}: a single-file partition changed")
        return
    if len(after) != 1 or not after[0].startswith("compacted-"):
        problems.append(f"{zone}/{key}: expected one compacted file, found {after}")
        return
    merged = f"{da}/{after[0]}"
    if ZONES[zone] == "text":
        order = sorted(before, key=lambda n: (mtime[(f"{zone}/{key}", n)], n))
        if read(merged) != b"".join(read(f"{db}/{n}") for n in order):
            problems.append(f"{zone}/{key}: not the sources joined oldest first")
        totals[2] += sum(os.path.getsize(f"{db}/{n}") for n in before)
        return
    sources = [f"{db}/{n}" for n in before]
    if any(pq.read_schema(s) != pq.read_schema(merged) for s in sources):
        problems.append(f"{zone}/{key}: Arrow schema differs")
    if physical(sources[0]) != physical(merged):
        problems.append(f"{zone}/{key}: physical types differ: {physical(sources[0])} vs {physical(merged)}")
    expected, got = rows(sources), rows([merged])
    totals[2] += len(got)
    if not expected.equals(got):
        problems.append(f"{zone}/{key}: rows differ ({len(expected)} expected, {len(got)} found)")


def main(before, after, mtimes_file, test_root):
    mtime = {}
    for line in open(mtimes_file):
        directory, ms, _size, name = line.split()
        mtime[(directory.split(test_root.rstrip("/") + "/", 1)[1], name)] = int(ms)
    problems = []
    for zone, kind in ZONES.items():
        pb, pa = partitions(before, zone), partitions(after, zone)
        if pb.keys() != pa.keys():
            problems.append(f"{zone}: partitions differ: {sorted(pb.keys() ^ pa.keys())}")
            continue
        totals = [0, 0, 0]  # visible files before, after; bytes (text) or rows (Parquet) compared
        for key in pb:
            compare_partition(zone, key, pb[key], pa[key], mtime, problems, totals)
        unit = "bytes" if kind == "text" else "rows"
        print(f"{zone:38s} {len(pb):4d} partitions, visible files {totals[0]:5d} -> {totals[1]:4d}, "
              f"{totals[2]} {unit} compared in merged partitions")
    print("\n".join(["DIFFERENCES:", *problems]) if problems else "OK: no differences")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:5]))
