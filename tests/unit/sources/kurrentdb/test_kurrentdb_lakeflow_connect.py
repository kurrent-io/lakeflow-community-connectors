"""Tests for the KurrentDB Lakeflow connector.

KurrentDB speaks gRPC / Arrow Flight SQL via ADBC, which the framework's HTTP
source simulator cannot intercept. So instead of a ``simulator_source`` spec,
these tests substitute the connector's three Flight SQL access seams
(``_discover_categories`` / ``_max_log_position`` / ``_fetch_events``) with an
in-memory event corpus. ``TestKurrentdbConnector`` then runs the full shared
``LakeflowConnectTests`` invariant suite against that corpus; the real
connector logic (discovery, schema, incremental offset/termination, record
mapping) is exercised end-to-end with no network. ``TestKurrentdbConnectorUnit``
adds targeted checks for SQL construction, auth, option parsing, and paging.
"""

import base64
import uuid
from datetime import datetime, timezone
from unittest import mock

import pytest

from databricks.labs.community_connector.sources.kurrentdb.kurrentdb import (
    RECORDS_SCHEMA,
    KurrentdbLakeflowConnect,
)
from tests.unit.sources.test_suite import LakeflowConnectTests

# Stand-in connection options. The connector never opens a real Flight SQL
# connection in these tests (the access seams are replaced with the corpus),
# so any well-formed values work.
STAND_IN_CONFIG = {
    "host": "simulator.kurrentdb.example",
    "port": "2113",
    "username": "simulator",
    "password": "simulator-fake-password",
}


def _event(log_position: int, category: str, schema_name: str, revision: int, payload: str) -> dict:
    """Build one raw ``kdb.records`` row as the ADBC layer would return it."""
    return {
        "log_position": log_position,
        "commit_position": log_position,
        "stream": f"{category}-{uuid.UUID(int=log_position)}",
        "stream_revision": revision,
        "category": category,
        "schema_name": schema_name,
        "record_id": uuid.UUID(int=log_position).bytes,  # 16-byte UUID, as a BLOB
        "created_at": 1_716_800_000_000 + log_position,  # Unix UTC milliseconds
        "deleted": False,
        "data": payload,
        "metadata": '{"$correlationId": "%s"}' % uuid.UUID(int=log_position),
    }


# Three categories. ``payment`` holds the global max log_position (500), so the
# ``loanRequest`` / ``order`` tables exercise the "category max < ceiling"
# convergence path while ``payment`` exercises the "cursor == ceiling"
# short-circuit.
CORPUS = [
    _event(100, "loanRequest", "LoanRequested", 0, '{"Amount": 1000}'),
    _event(250, "loanRequest", "CreditChecked", 1, '{"Score": 720}'),
    _event(400, "loanRequest", "LoanApproved", 2, '{"Approver": "ada"}'),
    _event(150, "order", "OrderPlaced", 0, '{"Sku": "A-1"}'),
    _event(300, "order", "OrderShipped", 1, '{"Carrier": "UPS"}'),
    _event(500, "payment", "PaymentReceived", 0, '{"Amount": 1000}'),
]


def _fake_discover_categories(self) -> list:
    return sorted({row["category"] for row in CORPUS})


def _fake_max_log_position(self):
    positions = [row["log_position"] for row in CORPUS]
    return max(positions) if positions else None


def _fake_fetch_events(self, category, since, ceiling, limit) -> list:
    rows = [
        dict(row)
        for row in CORPUS
        if row["category"] == category
        and row["log_position"] <= ceiling
        and (since is None or row["log_position"] > since)
    ]
    rows.sort(key=lambda r: r["log_position"])
    return rows[: int(limit)]


def make_connector(**overrides) -> KurrentdbLakeflowConnect:
    config = dict(STAND_IN_CONFIG)
    config.update(overrides)
    return KurrentdbLakeflowConnect(config)


@pytest.fixture
def corpus_connector():
    """A connector whose Flight SQL seams are backed by the in-memory corpus."""
    patchers = [
        mock.patch.object(
            KurrentdbLakeflowConnect, "_discover_categories", _fake_discover_categories
        ),
        mock.patch.object(KurrentdbLakeflowConnect, "_max_log_position", _fake_max_log_position),
        mock.patch.object(KurrentdbLakeflowConnect, "_fetch_events", _fake_fetch_events),
    ]
    for patcher in patchers:
        patcher.start()
    try:
        yield make_connector()
    finally:
        for patcher in patchers:
            patcher.stop()


class TestKurrentdbConnector(LakeflowConnectTests):
    """Shared LakeflowConnect invariant suite against the KurrentDB corpus."""

    connector_class = KurrentdbLakeflowConnect
    simulator_source = None  # gRPC/Flight SQL: not an HTTP simulator source.

    @classmethod
    def setup_class(cls):
        # Override the base setup_class: we do not install the HTTP source
        # Simulator (it cannot stand in for gRPC). Instead we patch the
        # connector's Flight SQL access seams to serve the corpus.
        cls.config = dict(STAND_IN_CONFIG)
        cls.table_configs = {}
        cls._patchers = [
            mock.patch.object(
                KurrentdbLakeflowConnect, "_discover_categories", _fake_discover_categories
            ),
            mock.patch.object(
                KurrentdbLakeflowConnect, "_max_log_position", _fake_max_log_position
            ),
            mock.patch.object(KurrentdbLakeflowConnect, "_fetch_events", _fake_fetch_events),
        ]
        for patcher in cls._patchers:
            patcher.start()
        cls.connector = cls.connector_class(cls.config)

    @classmethod
    def teardown_class(cls):
        for patcher in getattr(cls, "_patchers", []):
            patcher.stop()
        cls._patchers = []


class TestKurrentdbConnectorUnit:
    """Targeted unit tests for connection wiring, SQL building, and reads."""

    # ------------------------------------------------------------------
    # Connection wiring / option parsing
    # ------------------------------------------------------------------

    def test_endpoint_uri_tls_default(self):
        assert make_connector()._endpoint_uri() == "grpc+tls://simulator.kurrentdb.example:2113"

    def test_endpoint_uri_plaintext(self):
        connector = make_connector(use_tls="false", host="localhost")
        assert connector._endpoint_uri() == "grpc://localhost:2113"

    def test_basic_auth_header(self):
        connector = make_connector(username="admin", password="changeit")
        expected = "Basic " + base64.b64encode(b"admin:changeit").decode("ascii")
        assert connector._basic_auth_header() == expected

    def test_missing_host_raises(self):
        with pytest.raises(ValueError):
            KurrentdbLakeflowConnect({"username": "u", "password": "p"})

    def test_missing_credentials_raises(self):
        with pytest.raises(ValueError):
            KurrentdbLakeflowConnect({"host": "h"})

    # ------------------------------------------------------------------
    # list_tables
    # ------------------------------------------------------------------

    def test_categories_override_skips_discovery(self):
        connector = make_connector(categories="alpha, beta ,gamma")
        with mock.patch.object(
            KurrentdbLakeflowConnect,
            "_execute_query",
            side_effect=AssertionError("discovery should not run when categories pinned"),
        ):
            assert connector.list_tables() == ["alpha", "beta", "gamma"]

    def test_discovered_categories(self, corpus_connector):
        assert corpus_connector.list_tables() == ["loanRequest", "order", "payment"]

    # ------------------------------------------------------------------
    # SQL building (real methods, _execute_query patched to capture SQL)
    # ------------------------------------------------------------------

    @staticmethod
    def _capture_sql():
        captured = []

        def fake_exec(self, sql):
            captured.append(sql)
            return []

        return captured, fake_exec

    def test_fetch_events_sql(self):
        captured, fake_exec = self._capture_sql()
        with mock.patch.object(KurrentdbLakeflowConnect, "_execute_query", fake_exec):
            make_connector()._fetch_events("loanRequest", 100, 500, 50)
        sql = captured[0]
        assert "FROM kdb.records" in sql
        assert "category = 'loanRequest'" in sql
        assert "log_position <= 500" in sql
        assert "log_position > 100" in sql
        assert "ORDER BY log_position" in sql
        assert "LIMIT 50" in sql

    def test_fetch_events_first_read_has_no_lower_bound(self):
        captured, fake_exec = self._capture_sql()
        with mock.patch.object(KurrentdbLakeflowConnect, "_execute_query", fake_exec):
            make_connector()._fetch_events("order", None, 500, 10)
        sql = captured[0]
        assert "log_position >" not in sql  # no `since` bound on the first read
        assert "log_position <= 500" in sql

    def test_fetch_events_escapes_single_quote_in_category(self):
        captured, fake_exec = self._capture_sql()
        with mock.patch.object(KurrentdbLakeflowConnect, "_execute_query", fake_exec):
            make_connector()._fetch_events("ev'il", None, 9, 5)
        assert "category = 'ev''il'" in captured[0]

    def test_discover_categories_sql(self):
        captured, fake_exec = self._capture_sql()
        with mock.patch.object(KurrentdbLakeflowConnect, "_execute_query", fake_exec):
            make_connector()._discover_categories()
        assert "SELECT DISTINCT category FROM kdb.records" in captured[0]

    def test_max_log_position_parse(self):
        def fake_exec(self, sql):
            assert "MAX(log_position)" in sql
            return [{"max_log_position": 4242}]

        with mock.patch.object(KurrentdbLakeflowConnect, "_execute_query", fake_exec):
            assert make_connector()._max_log_position() == 4242

    def test_max_log_position_empty_log(self):
        with mock.patch.object(
            KurrentdbLakeflowConnect,
            "_execute_query",
            lambda self, sql: [{"max_log_position": None}],
        ):
            assert make_connector()._max_log_position() is None

    # ------------------------------------------------------------------
    # Record mapping
    # ------------------------------------------------------------------

    def test_map_record(self):
        connector = make_connector()
        rid = uuid.UUID(int=7)
        raw = {
            "log_position": 100,
            "commit_position": 99,
            "stream": "order-x",
            "stream_revision": 3,
            "category": "order",
            "schema_name": "OrderPlaced",
            "record_id": rid.bytes,
            "created_at": 1_716_800_000_000,
            "deleted": False,
            "data": '{"a": 1}',
            "metadata": "{}",
        }
        rec = connector._map_record(raw)
        assert rec["event_id"] == str(rid)
        assert (
            rec["created_at"]
            == datetime.fromtimestamp(1_716_800_000_000 / 1000.0, tz=timezone.utc).isoformat()
        )
        assert rec["data"] == '{"a": 1}'
        assert rec["log_position"] == 100
        assert set(rec.keys()) == {f.name for f in RECORDS_SCHEMA.fields}

    def test_map_record_bytes_payload_and_nulls(self):
        connector = make_connector()
        raw = {
            "log_position": 1,
            "category": "c",
            "stream": "s",
            "schema_name": "E",
            "record_id": None,
            "created_at": None,
            "data": b'{"x": 1}',
            "metadata": None,
        }
        rec = connector._map_record(raw)
        assert rec["event_id"] is None
        assert rec["created_at"] is None
        assert rec["data"] == '{"x": 1}'
        assert rec["metadata"] is None

    # ------------------------------------------------------------------
    # Incremental reads: offset advance, no dup/gap, termination
    # ------------------------------------------------------------------

    def test_incremental_paging_no_dup_no_gap(self, corpus_connector):
        seen = []
        offset = {}
        for _ in range(20):
            records, offset = corpus_connector.read_table(
                "loanRequest", offset, {"max_records_per_batch": "1"}
            )
            batch = [r["log_position"] for r in records]
            if not batch:
                break
            seen.extend(batch)
        assert seen == [100, 250, 400]  # ascending, no duplicates, no gaps

        # A further read at the final offset converges (returns the same offset).
        records, converged = corpus_connector.read_table(
            "loanRequest", offset, {"max_records_per_batch": "1"}
        )
        assert list(records) == []
        assert converged == offset

    def test_ceiling_short_circuits_at_max(self, corpus_connector):
        # payment's only event sits at the global ceiling (500): first read
        # returns it, second read is at the ceiling and converges.
        records, off1 = corpus_connector.read_table("payment", {}, {})
        assert [r["log_position"] for r in records] == [500]
        assert off1 == {"log_position": 500}

        records, off2 = corpus_connector.read_table("payment", off1, {})
        assert list(records) == []
        assert off2 == off1

    def test_start_position_floor(self, corpus_connector):
        records, _ = corpus_connector.read_table("loanRequest", {}, {"start_position": "100"})
        assert [r["log_position"] for r in records] == [250, 400]  # strictly > 100

    def test_unknown_category_raises(self, corpus_connector):
        with pytest.raises(ValueError):
            corpus_connector.read_table("does-not-exist", {}, {})

    def test_metadata_is_append_with_log_position_cursor(self, corpus_connector):
        meta = corpus_connector.read_table_metadata("order", {})
        assert meta["ingestion_type"] == "append"
        assert meta["cursor_field"] == "log_position"
        assert meta["primary_keys"] == ["log_position"]

    def test_schema_is_uniform_across_categories(self, corpus_connector):
        schemas = {
            table: corpus_connector.get_table_schema(table, {})
            for table in corpus_connector.list_tables()
        }
        assert all(schema == RECORDS_SCHEMA for schema in schemas.values())

    def test_every_declared_column_populated_by_corpus(self, corpus_connector):
        # Mirrors the framework's column-coverage invariant (skipped by the
        # generic suite without a simulator_source): every declared column is
        # non-null in at least one emitted record.
        populated = set()
        for table in corpus_connector.list_tables():
            records, _ = corpus_connector.read_table(table, {}, {})
            for rec in records:
                populated.update(k for k, v in rec.items() if v is not None)
        declared = {f.name for f in RECORDS_SCHEMA.fields}
        assert declared <= populated, f"never-populated columns: {declared - populated}"
