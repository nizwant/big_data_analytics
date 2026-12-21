"""Writes a table's changelog to a Cassandra table, from inside a speed layer job.

Flink 1.20 has no Cassandra SQL connector, so the rt_* jobs write with the Python driver. Every
write is an upsert of one row, so a repeat after a restart (at least once) changes nothing.

This module runs on the TaskManagers (the jobs ship it with add_python_file), which therefore
need cassandra-driver (src/pyflink/Dockerfile).
"""

from pyflink.common import RowKind
from pyflink.datastream import MapFunction


class CassandraUpsert(MapFunction):
    """INSERT for every new or updated row; the row's fields are in the order of `columns`.

    Retractions are skipped: an update is written when its new row arrives, and the rows of
    these tables never need to be deleted (they expire by TTL).
    """

    def __init__(self, host: str, keyspace: str, table: str, columns: list[str]):
        self.host = host
        self.keyspace = keyspace
        self.table = table
        self.columns = columns

    def open(self, runtime_context):
        from cassandra.cluster import Cluster

        self.cluster = Cluster([self.host], connect_timeout=15)
        self.session = self.cluster.connect(self.keyspace)
        names = ", ".join(f'"{c}"' for c in self.columns)
        marks = ", ".join("?" for _ in self.columns)
        self.statement = self.session.prepare(f"INSERT INTO {self.table} ({names}) VALUES ({marks})")

    def map(self, row):
        if row.get_row_kind() not in (RowKind.INSERT, RowKind.UPDATE_AFTER):
            return False
        self.session.execute(self.statement, [row[i] for i in range(len(self.columns))])
        return True

    def close(self):
        if getattr(self, "cluster", None) is not None:
            self.cluster.shutdown()
