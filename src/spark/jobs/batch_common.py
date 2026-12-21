"""Settings and writers shared by the batch jobs that fill the dashboard tables
(package_aggregates.py, mirror_aggregates.py, data_quality.py).

Each job computes a view as a DataFrame with a string column dt (the partition of the HDFS copy) and
writes it twice, the way package_daily_downloads.py does: to a Cassandra table (created by
deploy/cassandra_init.sh) and as Parquet to HDFS /data/batch/<view>/dt=YYYY-MM-DD.
"""

import os

from pyspark.sql import functions as F

HDFS_ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/data")
KEYSPACE = os.environ.get("CASSANDRA_KEYSPACE", "cran_analytics")


def count_if(condition):
    return F.count(F.when(condition, True))


def logger(spark, name):
    """A log4j logger, so the lines also reach the driver log in HDFS (print does not)."""
    return spark._jvm.org.apache.logging.log4j.LogManager.getLogger(name)


def path_exists(spark, path):
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    return hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).exists(hadoop_path)


def write_view(spark, df, table, hdfs_path, date_column, table_columns=None):
    """Upserts df into the Cassandra table (an insert with an existing key is an update) and replaces,
    in the HDFS copy, the dt partitions that df holds.

    df has a string column dt and the date column that the table is keyed by; each is dropped from the
    copy that does not need it (the table has the date column, the Parquet directory has dt). table_columns
    selects (and orders) the columns of the table when it has fewer than df, e.g. no date column.
    """
    # Only the partitions in df are replaced, so a snapshot view (keyed by as_of) keeps its earlier ones.
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    # One file per partition.
    df.drop(date_column).repartition("dt").write.mode("overwrite").partitionBy("dt").parquet(hdfs_path)
    (
        (df.select(*table_columns) if table_columns else df.drop("dt"))
        .write.format("org.apache.spark.sql.cassandra")
        .options(keyspace=KEYSPACE, table=table)
        .mode("append")
        .save()
    )
