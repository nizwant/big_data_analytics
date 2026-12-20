"""Unit tests of the GeoIP lookup helpers (pure Python: no Spark, no maxminddb, no .mmdb file).

Run: cd src/spark && python -m pytest
"""

import ipaddress

import geoip

# Shaped like DB-IP Lite records (GeoIP2 layout).
WARSAW = {
    "city": {"names": {"en": "Warsaw"}},
    "continent": {"code": "EU", "names": {"en": "Europe"}},
    "country": {"iso_code": "PL", "names": {"en": "Poland"}},
    "location": {"latitude": 52.2298, "longitude": 21.0118},
    "subdivisions": [{"names": {"en": "Mazovia"}}],
}
ORANGE = {"autonomous_system_number": 5617, "autonomous_system_organization": "Orange Polska Spolka Akcyjna"}
UNKNOWN = ("ZZ", None, "", "", None, None, 0, None)


class FakeReader:
    """Stands in for a maxminddb reader: .get(address) with an ipaddress object."""

    def __init__(self, records):
        self.records = {ipaddress.ip_address(k): v for k, v in records.items()}
        self.calls = []

    def get(self, address):
        self.calls.append(address)
        return self.records.get(address)


class IPv4OnlyReader(FakeReader):
    """maxminddb raises ValueError for an IPv6 address in an IPv4-only file."""

    def get(self, address):
        if address.version == 6:
            raise ValueError("IPv6 address in an IPv4-only database")
        return super().get(address)


def test_client_ip_accepts_ipv4_and_ipv6():
    assert geoip.client_ip("154.222.110.56") == ipaddress.ip_address("154.222.110.56")
    assert geoip.client_ip("2001:db8::1") == ipaddress.ip_address("2001:db8::1")


def test_client_ip_drops_dev_replay_suffix_and_spaces():
    assert geoip.client_ip("1.2.3.4#7") == ipaddress.ip_address("1.2.3.4")
    assert geoip.client_ip(" 1.2.3.4 ") == ipaddress.ip_address("1.2.3.4")


def test_client_ip_rejects_garbage():
    for raw in (None, "", "-", "not-an-ip", "1.2.3.400", "#3"):
        assert geoip.client_ip(raw) is None, raw


def test_fields_of_full_records():
    assert geoip.fields(WARSAW, ORANGE) == (
        "PL", "Poland", "Mazovia", "Warsaw", 52.2298, 21.0118, 5617, "Orange Polska Spolka Akcyjna",
    )


def test_fields_country_only_record():
    record = {"country": {"iso_code": "US", "names": {"en": "United States"}}}
    assert geoip.fields(record, None) == ("US", "United States", "", "", None, None, 0, None)


def test_fields_of_missing_records_are_unknown():
    assert geoip.fields(None, None) == UNKNOWN
    assert geoip.fields({}, {}) == UNKNOWN
    assert geoip.fields({"subdivisions": []}, None) == UNKNOWN


def test_lookup_uses_both_readers():
    city = FakeReader({"83.0.0.1": WARSAW})
    asn = FakeReader({"83.0.0.1": ORANGE})
    assert geoip.lookup(city, asn, "83.0.0.1#2")[:4] == ("PL", "Poland", "Mazovia", "Warsaw")
    assert geoip.lookup(city, asn, "83.0.0.1")[6:] == (5617, "Orange Polska Spolka Akcyjna")


def test_lookup_of_unlisted_or_invalid_ip_is_unknown():
    city, asn = FakeReader({}), FakeReader({})
    assert geoip.lookup(city, asn, "203.0.113.7") == UNKNOWN
    assert geoip.lookup(city, asn, "garbage") == UNKNOWN
    assert len(city.calls) == 1  # garbage never reaches the reader


def test_lookup_survives_reader_value_error():
    city = IPv4OnlyReader({"83.0.0.1": WARSAW})
    assert geoip.lookup(city, FakeReader({}), "2001:db8::1") == UNKNOWN
    assert geoip.lookup(city, FakeReader({}), "83.0.0.1")[0] == "PL"
