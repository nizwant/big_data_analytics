"""GeoIP lookup of client IPs in MaxMind DB (.mmdb) files: DB-IP Lite city and ASN editions.

Pure Python (like heavy_clients.py), so the unit tests need no Spark. maxminddb, pandas and
pyspark are imported only where they are used. geo_daily_downloads.py ships this module to the
executors (addPyFile) and the two .mmdb files from HDFS /data/ref/geoip (addFile), where
lookup_batches reads them.

The records follow the GeoIP2 layout (DB-IP's lite files use it too), so GeoLite2 files would
work unchanged. Unknown values are not null, as they end up in Cassandra clustering keys:
country UNKNOWN_COUNTRY ("ZZ", the ISO 3166 code for an unknown country), region and city "",
ASN 0. Private, reserved and documentation addresses (e.g. 203.0.113.0/24 of the e2e tests)
are not in the files, so they are unknown.

Data: IP Geolocation by DB-IP (https://db-ip.com), CC BY 4.0.
"""

import ipaddress
from functools import lru_cache
from typing import Any, Mapping, Optional

UNKNOWN_COUNTRY = "ZZ"
UNKNOWN_ASN = 0

# Output of lookup_batches: the input key and the result of lookup().
GEO_COLUMNS = (
    "client_ip", "country_iso", "country_name", "region", "city",
    "latitude", "longitude", "asn", "as_org",
)
GEO_SCHEMA = (
    "client_ip string, country_iso string, country_name string, region string, city string, "
    "latitude double, longitude double, asn long, as_org string"
)


def client_ip(raw: Optional[str]):
    """The address in a log's ip field, or None if it is not one.

    Drops the dev replay's `#<copy>` suffix (backfill_cran_logs.py --replicate-days), the same
    rule as client_key() in heavy_clients_poc.py.
    """
    if not raw:
        return None
    try:
        return ipaddress.ip_address(raw.split("#", 1)[0].strip())
    except ValueError:
        return None


def _get(record: Optional[Mapping[str, Any]], *keys):
    for key in keys:
        if not isinstance(record, Mapping):
            return None
        record = record.get(key)
    return record


def fields(city_rec: Optional[Mapping], asn_rec: Optional[Mapping]) -> tuple:
    """(country_iso, country_name, region, city, latitude, longitude, asn, as_org) of two records."""
    subdivisions = _get(city_rec, "subdivisions") or [None]
    return (
        _get(city_rec, "country", "iso_code") or UNKNOWN_COUNTRY,
        _get(city_rec, "country", "names", "en"),
        _get(subdivisions[0], "names", "en") or "",
        _get(city_rec, "city", "names", "en") or "",
        _get(city_rec, "location", "latitude"),
        _get(city_rec, "location", "longitude"),
        _get(asn_rec, "autonomous_system_number") or UNKNOWN_ASN,
        _get(asn_rec, "autonomous_system_organization"),
    )


def _record(reader, address):
    try:
        return reader.get(address)
    except ValueError:  # e.g. an IPv6 address in an IPv4-only file
        return None


def lookup(city_reader, asn_reader, raw_ip: Optional[str]) -> tuple:
    """fields() of a log's ip field; readers are maxminddb readers (anything with .get(ip))."""
    address = client_ip(raw_ip)
    if address is None:
        return fields(None, None)
    return fields(_record(city_reader, address), _record(asn_reader, address))


@lru_cache(maxsize=None)
def open_reader(path: str):
    """One memory-mapped reader per file and Python worker (Spark reuses its workers)."""
    import maxminddb

    return maxminddb.open_database(path, maxminddb.MODE_MMAP)


def lookup_batches(batches, city_file: str, asn_file: str):
    """mapInPandas: DataFrames with a column client_ip -> DataFrames of GEO_COLUMNS.

    city_file and asn_file are the names the files were added under (SparkContext.addFile).
    """
    import pandas as pd
    from pyspark import SparkFiles

    city_reader = open_reader(SparkFiles.get(city_file))
    asn_reader = open_reader(SparkFiles.get(asn_file))
    for pdf in batches:
        rows = [(ip, *lookup(city_reader, asn_reader, ip)) for ip in pdf["client_ip"]]
        yield pd.DataFrame(rows, columns=list(GEO_COLUMNS))
