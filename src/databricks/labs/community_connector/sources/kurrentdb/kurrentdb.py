"""KurrentDB source connector for Lakeflow Community Connectors.

Implements the :class:`LakeflowConnect` interface against KurrentDB's
Arrow Flight SQL endpoint (KurrentDB v26.1+). KurrentDB is an append-only
event-sourcing database; every event is exposed through a single Flight SQL
virtual table, ``kdb.records``, with a globally-ordered, monotonically
increasing ``log_position`` column.

Connector model
---------------
Each KurrentDB **category** (the prefix of a stream name before the first
dash — e.g. ``loanRequest`` for ``loanRequest-<uuid>``) is exposed as one
ingestible table. The connector auto-discovers categories with
``SELECT DISTINCT category FROM kdb.records`` unless an explicit
``categories`` connection option pins the set. Each row is one raw event
carrying the ``kdb.records`` envelope plus the ``data`` / ``metadata`` JSON
payloads as strings — i.e. the "Bronze" landing shape. Typed projection of
the JSON payload is intentionally left to the downstream pipeline (Silver),
exactly as in the KurrentDB → Databricks medallion reference architecture.

Incremental reads
------------------
``log_position`` is the cursor and the ingestion is ``append``. Because
``log_position`` is globally unique and strictly increasing, incremental
reads are exact with a plain ``WHERE log_position > <offset>`` filter — there
is no cursor-tie problem, so no client-side truncation is needed and no row
is ever re-emitted or skipped across microbatches.

Termination (Trigger.AvailableNow): the connector records the current
maximum ``log_position`` once per instance (``_ceiling``) and never reads
past it. Under continuous writes this guarantees ``read_table`` eventually
returns ``end_offset == start_offset`` and the trigger converges; the next
trigger creates a fresh instance and picks up a new ceiling.

Authentication
--------------
KurrentDB Flight SQL uses a Basic-auth handshake that returns a bearer token
for the session. The ``adbc-driver-flightsql`` client does not negotiate
Basic auth on its own, so the connector base64-encodes the credentials and
passes them as the ``Authorization`` header on connect (the documented
KurrentDB ADBC pattern). Connections are gRPC + TLS by default on port 2113.
"""

import base64
import logging
import uuid
from datetime import datetime, timezone
from typing import Iterator, List, Optional

from pyspark.sql.types import (
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from databricks.labs.community_connector.interface import LakeflowConnect

logger = logging.getLogger(__name__)


# The single Flight SQL virtual table KurrentDB exposes its event log through.
KDB_RECORDS_TABLE = "kdb.records"

# Default per-microbatch row cap. KurrentDB Flight SQL has no built-in
# result-size guard, so every read is bounded by a server-side LIMIT. 50k
# rows is a sensible Spark microbatch size; override per table via the
# ``max_records_per_batch`` table option.
DEFAULT_BATCH_LIMIT = 50_000

# Best-effort per-query gRPC deadline (seconds). Applied to the ADBC
# statement so a stuck read cannot hang the connector indefinitely. Set
# via the ``query_timeout_seconds`` connection option.
DEFAULT_QUERY_TIMEOUT_SECONDS = 300

# Statement-option key for the Flight SQL query RPC timeout. This string key
# is part of the stable ADBC option namespace; applied best-effort so an
# unsupported driver build never breaks the connector.
_ADBC_QUERY_TIMEOUT_OPTION = "adbc.flight.sql.rpc.timeout_seconds.query"


# Schema of every category table. All categories share the ``kdb.records``
# envelope, so the schema is uniform and independent of the table name.
# Columns mirror the KurrentDB Flight SQL surface; ``data`` / ``metadata``
# are kept as JSON strings (schema-on-read downstream). ``schema_name`` is
# KurrentDB's name for the event type. ``event_id`` is the event's UUID,
# surfaced from the binary ``record_id`` column as a string.
RECORDS_SCHEMA = StructType(
    [
        StructField("log_position", LongType(), nullable=False),
        StructField("commit_position", LongType(), nullable=True),
        StructField("stream", StringType(), nullable=False),
        StructField("stream_revision", LongType(), nullable=True),
        StructField("category", StringType(), nullable=False),
        StructField("schema_name", StringType(), nullable=False),
        StructField("event_id", StringType(), nullable=True),
        StructField("created_at", TimestampType(), nullable=True),
        StructField("deleted", BooleanType(), nullable=True),
        StructField("data", StringType(), nullable=True),
        StructField("metadata", StringType(), nullable=True),
    ]
)

# Columns the connector selects from kdb.records, in order. ``created_at`` is
# fetched raw (Unix UTC milliseconds) and converted in Python — see
# ``_epoch_ms_to_iso``. ``record_id`` is the binary event UUID.
_SELECT_COLUMNS = [
    "log_position",
    "commit_position",
    "stream",
    "stream_revision",
    "category",
    "schema_name",
    "record_id",
    "created_at",
    "deleted",
    "data",
    "metadata",
]

# Append ingestion: log_position is the strictly-increasing global cursor and
# the natural unique key for an event. primary_keys + cursor_field are
# informational on an append table (the framework appends rather than merges),
# but both are accurate and mirror the append-with-keys pattern used by other
# connectors in this repo.
RECORDS_METADATA = {
    "primary_keys": ["log_position"],
    "cursor_field": "log_position",
    "ingestion_type": "append",
}


def _truthy(value: Optional[str], default: bool) -> bool:
    """Interpret a string connection option as a boolean."""
    if value is None:
        return default
    return str(value).strip().lower() in ("true", "1", "yes", "y", "on")


def _escape_sql_literal(value: str) -> str:
    """Escape a string for safe inclusion as a single-quoted SQL literal.

    Category names originate from the source, but escaping single quotes is
    both correct (a category could legitimately contain one) and a
    defense-in-depth guard against query breakage. Numeric values
    (log_position, limits) are coerced with ``int()`` at the call site and
    are never interpolated as strings.
    """
    return value.replace("'", "''")


def _epoch_ms_to_iso(value) -> Optional[str]:
    """Convert KurrentDB's ``created_at`` (Unix UTC milliseconds) to ISO-8601.

    The framework's TimestampType parser treats a bare int/float as epoch
    *seconds*, so the millisecond value must be converted to an ISO string
    here. Returns ``None`` for missing/!numeric input (→ SQL NULL). Accepts a
    ``datetime`` defensively in case a future driver returns a typed value.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.isoformat()
    try:
        ms = int(value)
    except (TypeError, ValueError):
        return None
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).isoformat()


def _record_id_to_str(value) -> Optional[str]:
    """Render KurrentDB's binary ``record_id`` as a string.

    16-byte values are formatted as a canonical UUID (KurrentDB event ids are
    UUIDs); other byte strings fall back to hex. Strings pass through.
    """
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray)):
        raw = bytes(value)
        if len(raw) == 16:
            return str(uuid.UUID(bytes=raw))
        return raw.hex()
    return str(value)


def _to_text(value) -> Optional[str]:
    """Coerce a ``data`` / ``metadata`` payload to text, decoding bytes."""
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).decode("utf-8", "replace")
    return value if isinstance(value, str) else str(value)


class KurrentdbLakeflowConnect(LakeflowConnect):
    """LakeflowConnect implementation for KurrentDB Arrow Flight SQL."""

    def __init__(self, options: dict) -> None:
        super().__init__(options)

        self._host = options.get("host")
        if not self._host:
            raise ValueError(
                "KurrentDB connector requires a 'host' option "
                "(the Flight SQL endpoint host, e.g. "
                "'<cluster-id>.mesdb.eventstore.cloud')."
            )
        self._port = str(options.get("port") or "2113")

        self._username = options.get("username")
        self._password = options.get("password")
        if not self._username or not self._password:
            raise ValueError("KurrentDB connector requires 'username' and 'password' options.")

        # TLS on by default (KurrentDB Flight SQL is TLS-by-default). Allow
        # disabling for plaintext local clusters, and skipping verification
        # for self-signed certs in dev.
        self._use_tls = _truthy(options.get("use_tls"), default=True)
        self._tls_skip_verify = _truthy(options.get("tls_skip_verify"), default=False)

        try:
            self._query_timeout_seconds = int(
                options.get("query_timeout_seconds") or DEFAULT_QUERY_TIMEOUT_SECONDS
            )
        except (TypeError, ValueError):
            self._query_timeout_seconds = DEFAULT_QUERY_TIMEOUT_SECONDS

        # Optional explicit category set. When provided, list_tables() returns
        # exactly these and no discovery query is issued.
        raw_categories = options.get("categories")
        if raw_categories:
            self._categories_override: Optional[List[str]] = [
                c.strip() for c in raw_categories.split(",") if c.strip()
            ]
        else:
            self._categories_override = None

        self._conn = None
        self._tables_cache: Optional[List[str]] = None
        # Ingestion ceiling: the max log_position observed at first read,
        # captured once so a trigger never chases continuously-arriving data.
        self._ceiling_value: Optional[int] = None
        self._ceiling_resolved = False

    # ------------------------------------------------------------------
    # LakeflowConnect API
    # ------------------------------------------------------------------

    def list_tables(self) -> List[str]:
        """Return the ingestible tables — one per KurrentDB category."""
        if self._categories_override is not None:
            return list(self._categories_override)
        if self._tables_cache is None:
            self._tables_cache = self._discover_categories()
        return list(self._tables_cache)

    def get_table_schema(self, table_name: str, table_options: dict) -> StructType:
        """Return the (uniform) kdb.records envelope schema for a category."""
        self._validate_table(table_name)
        return RECORDS_SCHEMA

    def read_table_metadata(self, table_name: str, table_options: dict) -> dict:
        """Return append metadata: log_position cursor, append ingestion."""
        self._validate_table(table_name)
        return dict(RECORDS_METADATA)

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict
    ) -> tuple[Iterator[dict], dict]:
        """Read one microbatch of new events for a category.

        Selects ``log_position > start`` (and ``<= ceiling``) ordered ascending
        with a server-side LIMIT. Because log_position is unique and
        monotonic, the returned offset is the batch's max log_position and the
        next call resumes exactly after it — no duplicates, no gaps. Returns
        ``(empty, start_offset)`` once the category is drained up to the
        ceiling, signalling Trigger.AvailableNow termination.
        """
        self._validate_table(table_name)
        category = table_name

        try:
            limit = int(table_options.get("max_records_per_batch", DEFAULT_BATCH_LIMIT))
        except (TypeError, ValueError):
            limit = DEFAULT_BATCH_LIMIT
        if limit <= 0:
            limit = DEFAULT_BATCH_LIMIT

        since = self._resolve_start(start_offset, table_options)

        ceiling = self._ceiling()
        if ceiling is None:
            # Empty log — nothing to read; converge immediately.
            return iter([]), (start_offset or {})
        if since is not None and since >= ceiling:
            # Caught up to the init-time ceiling — terminate the trigger.
            return iter([]), start_offset

        raw_rows = self._fetch_events(category, since, ceiling, limit)
        if not raw_rows:
            return iter([]), (start_offset or {})

        records = [self._map_record(row) for row in raw_rows]
        max_position = max(int(row["log_position"]) for row in raw_rows)
        end_offset = {"log_position": max_position}
        if start_offset and end_offset == start_offset:
            return iter([]), start_offset
        return iter(records), end_offset

    # ------------------------------------------------------------------
    # Offset resolution & validation
    # ------------------------------------------------------------------

    @staticmethod
    def _resolve_start(start_offset: dict, table_options: dict) -> Optional[int]:
        """Resolve the exclusive lower-bound log_position for a read.

        Priority: the checkpointed offset, then a user-supplied
        ``start_position`` table option, else ``None`` (read from the
        beginning of the log).
        """
        if start_offset and start_offset.get("log_position") is not None:
            return int(start_offset["log_position"])
        raw_start = table_options.get("start_position")
        if raw_start not in (None, ""):
            try:
                return int(raw_start)
            except (TypeError, ValueError):
                logger.warning("Ignoring non-integer start_position=%r", raw_start)
        return None

    def _validate_table(self, table_name: str) -> None:
        tables = self.list_tables()
        if table_name not in tables:
            raise ValueError(
                f"Table '{table_name}' is not a known KurrentDB category. "
                f"Supported categories: {sorted(tables)}"
            )

    def _map_record(self, raw: dict) -> dict:
        """Translate a raw kdb.records row into the connector's row shape."""
        return {
            "log_position": raw.get("log_position"),
            "commit_position": raw.get("commit_position"),
            "stream": raw.get("stream"),
            "stream_revision": raw.get("stream_revision"),
            "category": raw.get("category"),
            "schema_name": raw.get("schema_name"),
            "event_id": _record_id_to_str(raw.get("record_id")),
            "created_at": _epoch_ms_to_iso(raw.get("created_at")),
            "deleted": raw.get("deleted"),
            "data": _to_text(raw.get("data")),
            "metadata": _to_text(raw.get("metadata")),
        }

    # ------------------------------------------------------------------
    # Source access seams (Flight SQL via ADBC)
    #
    # All network access funnels through these three methods so the rest of
    # the connector — discovery, schema, incremental offset/termination logic
    # — is exercised offline in tests by substituting an in-memory corpus.
    # ------------------------------------------------------------------

    def _discover_categories(self) -> List[str]:
        """Enumerate distinct categories present in the event log."""
        rows = self._execute_query(
            "SELECT DISTINCT category FROM kdb.records "
            "WHERE category IS NOT NULL ORDER BY category"
        )
        return [row["category"] for row in rows if row.get("category")]

    def _max_log_position(self) -> Optional[int]:
        """Return the current maximum log_position, or None if the log is empty."""
        rows = self._execute_query("SELECT MAX(log_position) AS max_log_position FROM kdb.records")
        if rows and rows[0].get("max_log_position") is not None:
            return int(rows[0]["max_log_position"])
        return None

    def _ceiling(self) -> Optional[int]:
        """Cache and return the init-time ingestion ceiling (max log_position)."""
        if not self._ceiling_resolved:
            self._ceiling_value = self._max_log_position()
            self._ceiling_resolved = True
        return self._ceiling_value

    def _fetch_events(
        self,
        category: str,
        since: Optional[int],
        ceiling: int,
        limit: int,
    ) -> List[dict]:
        """Fetch up to ``limit`` raw events for a category in (since, ceiling]."""
        where = [f"category = '{_escape_sql_literal(category)}'"]
        where.append(f"log_position <= {int(ceiling)}")
        if since is not None:
            where.append(f"log_position > {int(since)}")
        sql = (
            f"SELECT {', '.join(_SELECT_COLUMNS)} FROM {KDB_RECORDS_TABLE} "
            f"WHERE {' AND '.join(where)} "
            f"ORDER BY log_position LIMIT {int(limit)}"
        )
        return self._execute_query(sql)

    def _execute_query(self, sql: str) -> List[dict]:
        """Execute a SQL statement against KurrentDB and return rows as dicts.

        Uses the ADBC Arrow result path: ``fetch_arrow_table().to_pylist()``
        avoids per-row Python materialisation on the driver side and yields
        column→value dicts directly.
        """
        conn = self._connect()
        cursor = conn.cursor()
        try:
            self._apply_query_timeout(cursor)
            cursor.execute(sql)
            return cursor.fetch_arrow_table().to_pylist()
        finally:
            cursor.close()

    def _apply_query_timeout(self, cursor) -> None:
        """Best-effort per-query gRPC deadline. Never fatal if unsupported."""
        try:
            cursor.adbc_statement.set_options(
                **{_ADBC_QUERY_TIMEOUT_OPTION: f"{float(self._query_timeout_seconds)}"}
            )
        except Exception as exc:  # pragma: no cover - driver-version dependent
            logger.debug("Could not set ADBC query timeout: %s", exc)

    def _endpoint_uri(self) -> str:
        """Return the ADBC Flight SQL connection URI."""
        scheme = "grpc+tls" if self._use_tls else "grpc"
        return f"{scheme}://{self._host}:{self._port}"

    def _basic_auth_header(self) -> str:
        """Return the ``Authorization`` header value for the Basic-auth handshake."""
        encoded = base64.b64encode(f"{self._username}:{self._password}".encode("utf-8")).decode(
            "ascii"
        )
        return f"Basic {encoded}"

    def _connect(self):
        """Open (and cache) the ADBC Flight SQL connection to KurrentDB.

        ADBC and pyarrow are imported lazily so the module imports cleanly in
        environments without the driver installed (e.g. offline unit tests
        that substitute the source-access seams above).
        """
        if self._conn is not None:
            return self._conn

        import adbc_driver_flightsql.dbapi as flight_sql_dbapi
        from adbc_driver_flightsql import DatabaseOptions

        db_kwargs = {DatabaseOptions.AUTHORIZATION_HEADER.value: self._basic_auth_header()}
        if self._use_tls and self._tls_skip_verify:
            db_kwargs[DatabaseOptions.TLS_SKIP_VERIFY.value] = "true"

        self._conn = flight_sql_dbapi.connect(self._endpoint_uri(), db_kwargs=db_kwargs)
        return self._conn
