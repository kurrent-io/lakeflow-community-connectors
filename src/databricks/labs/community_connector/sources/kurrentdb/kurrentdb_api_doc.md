# **KurrentDB API Documentation**

> **Scope decision (Phase 1)** — KurrentDB is an event-sourcing database that
> exposes its entire event log through a single Arrow Flight SQL virtual table,
> `kdb.records` (KurrentDB v26.1+, feature DB-1970). There is no per-resource
> REST surface. The connector therefore models each KurrentDB **category** (the
> stream-name prefix before the first dash, e.g. `loanRequest` for
> `loanRequest-<uuid>`) as one ingestible table over `kdb.records`. The set of
> categories is discovered dynamically with `SELECT DISTINCT category`. No
> Airbyte/Fivetran/Singer connector for KurrentDB Flight SQL exists; this doc is
> derived from the official KurrentDB Flight SQL documentation and the Kurrent →
> Databricks reference architecture.

---

## **Authorization**

- **Transport**: Arrow Flight SQL over gRPC + TLS. Default endpoint port is
  **2113**. Connection URI form: `grpc+tls://<host>:2113` (or `grpc://` for a
  plaintext local cluster).
- **Chosen method**: HTTP Basic authentication handshake. The credentials are
  base64-encoded and supplied as an `Authorization: Basic <base64(user:pass)>`
  header on connect; KurrentDB returns a bearer token used for the rest of the
  session.
- **Client**: `adbc-driver-flightsql` (Arrow Database Connectivity). Raw
  `pyarrow.flight` cannot be used directly — KurrentDB's Flight SQL handler
  expects properly-serialized `CommandStatementQuery` protobuf messages, which
  ADBC constructs. The ADBC driver does **not** negotiate Basic auth on its own,
  hence the explicit `Authorization` header (the documented Kurrent pattern).
- **Connector storage**: `host`, `port`, `username`, `password`, plus TLS flags.
  No OAuth flow; no runtime token exchange beyond the Basic→bearer handshake the
  driver performs on connect.
- **Permissions**: reading the global event log (the `$all`-equivalent surface
  behind `kdb.records`) requires an **admin** user on KurrentDB v26.x.

### Example authenticated connection (Python, ADBC)

```python
import base64
import adbc_driver_flightsql.dbapi as dbapi
from adbc_driver_flightsql import DatabaseOptions

encoded = base64.b64encode(b"admin:changeit").decode()
conn = dbapi.connect(
    "grpc+tls://<cluster-id>.mesdb.eventstore.cloud:2113",
    db_kwargs={DatabaseOptions.AUTHORIZATION_HEADER.value: f"Basic {encoded}"},
)
cur = conn.cursor()
cur.execute("SELECT category, log_position FROM kdb.records ORDER BY log_position LIMIT 5")
arrow_table = cur.fetch_arrow_table()
```

### TLS

- TLS is on by default. For self-signed development clusters, either trust the
  CA (`GRPC_DEFAULT_SSL_ROOTS_FILE_PATH=/path/to/ca.crt`) or pass the ADBC
  `tls_skip_verify` option. Production should trust the CA rather than skip
  verification.

---

## **Object List**

The object list is **dynamic**. KurrentDB does not implement the Flight SQL
metadata RPCs (`GetCatalogs`/`GetDbSchemas`/`GetTables`), so the connector
enumerates ingestible objects with a query instead:

```sql
SELECT DISTINCT category FROM kdb.records WHERE category IS NOT NULL ORDER BY category
```

Each returned `category` becomes one table. A category is the portion of a
stream name before the first dash (KurrentDB's `$ce-<category>` projection
convention) — for example streams `order-1`, `order-2` belong to category
`order`. Operators may instead pin an explicit set via the `categories`
connection option, in which case no discovery query is issued.

All category tables share the same underlying virtual table and therefore the
same schema, pagination model, and cursor; they differ only by the
`category = '<name>'` filter applied at read time.

---

## **Object Schema**

The schema is **static and uniform** across every category table — it is the
`kdb.records` envelope. KurrentDB does not expose a column-metadata RPC, so the
schema is hard-coded from the documented `kdb.records` surface (KurrentDB
v26.1).

**Connector-exposed schema** (one row per event):

| Column | Type | Nullable | Description |
|---|---|---|---|
| `log_position` | long | no | Monotonic 64-bit global position. The ordering anchor and incremental cursor. |
| `commit_position` | long | yes | Commit position of the event's transaction. |
| `stream` | string | no | Stream id the event belongs to (e.g. `loanRequest-<uuid>`). |
| `stream_revision` | long | yes | 0-based revision of the event within its stream. |
| `category` | string | no | Stream category (the table key). |
| `schema_name` | string | no | **The event type** (e.g. `LoanRequested`). KurrentDB names this `schema_name`. |
| `event_id` | string | yes | The event's UUID, surfaced from the binary `record_id` column. |
| `created_at` | timestamp | yes | Event creation time. Stored in `kdb.records` as Unix UTC **milliseconds**; the connector converts to a UTC timestamp. |
| `deleted` | boolean | yes | Tombstone flag for soft-deleted streams. |
| `data` | string | yes | Event payload as JSON text (schema-on-read downstream). |
| `metadata` | string | yes | Event metadata as JSON text. |

> The raw `kdb.records` table also exposes `expires_at`, `stream_hash`,
> `schema_id`, and `schema_format`. These are operational/internal columns not
> needed for analytical ingestion and are intentionally omitted to keep the
> Bronze landing shape focused. They can be added in a subclass if required.

The `data` and `metadata` payloads are deliberately **not** parsed into typed
columns by the connector. Event payload shape varies by `schema_name` (event
type) and evolves over time; typed projection belongs in the downstream
(Silver) layer, which can apply `from_json` with a per-event-type schema. This
mirrors the Kurrent → Databricks medallion reference architecture.

---

## **Get Object Primary Keys**

There is no metadata endpoint. The primary key is **static**: every event has a
globally-unique `log_position`.

| Object | Primary Key | Notes |
|---|---|---|
| every category table | `log_position` | Globally unique and monotonically increasing across the whole log. `event_id` (the event UUID) is an equally-valid alternate key. |

---

## **Object's Ingestion Type**

Framework types: `cdc`, `cdc_with_deletes`, `snapshot`, `append`.

| Object | Ingestion type | Cursor field | Rationale |
|---|---|---|---|
| every category table | `append` | `log_position` | KurrentDB is an append-only event log. Events are immutable and never updated in place; new events always receive a higher `log_position`. There is no update or hard-delete feed to reconcile, so `append` is the faithful model. |

**Why not `cdc`/`cdc_with_deletes`**: events are immutable. A stream can be
soft-deleted (surfaced via the `deleted` column / tombstones) but individual
events are never mutated, so there is no upsert or delete-sync semantics to
implement. Downstream projections derive current state by replaying the append
stream.

**Cursor properties** (why `append` is exact here): `log_position` is **unique**
and **strictly increasing**. Unlike timestamp cursors, two events never share a
cursor value, so a plain `WHERE log_position > <offset>` advances without the
"same-cursor-tie" duplication/loss problem. No client-side truncation is
required; the server-side `LIMIT` bounds each microbatch and the next call
resumes exactly after the last `log_position`.

---

## **Read API for Data Retrieval**

### General pattern

- **Protocol**: Arrow Flight SQL; submit SQL via an ADBC cursor
  (`cur.execute(sql)`), retrieve results as an Arrow table
  (`cur.fetch_arrow_table()`). The KurrentDB query engine is DuckDB-backed and
  executes filters, ordering, and `LIMIT` server-side.
- **Result shape**: a single Arrow result set (columnar record batches).

### Incremental read

Read new events for a category since the last checkpointed position:

```sql
SELECT log_position, commit_position, stream, stream_revision,
       category, schema_name, record_id, created_at, deleted, data, metadata
FROM kdb.records
WHERE category = 'loanRequest'
  AND log_position <= <ceiling>      -- init-time max; see Termination
  AND log_position > <last_offset>   -- omitted on the first read
ORDER BY log_position
LIMIT <max_records_per_batch>
```

- **Cursor**: `log_position`. The connector records the batch's maximum
  `log_position` as the next offset.
- **Ordering**: `ORDER BY log_position` (ascending) is required so the max
  cursor is the last row and resumption is exact.
- **Pagination / admission control**: a server-side `LIMIT`
  (`max_records_per_batch`, default 50,000) bounds each microbatch. Because the
  cursor is unique, stopping at the `LIMIT` boundary and resuming with
  `log_position > <max>` is lossless.
- **Termination (Trigger.AvailableNow)**: the connector reads
  `SELECT MAX(log_position) FROM kdb.records` once per instance (the
  **ceiling**) and never reads past it. When `last_offset >= ceiling`, or the
  category has no further rows up to the ceiling, the read returns
  `end_offset == start_offset` and the trigger converges. The next trigger
  starts a fresh instance with a new ceiling.

### First-read lower bound

On the first read of the first run there is no checkpoint. The connector reads
from the beginning of the log by default (no lower bound), or from a
user-supplied `start_position` (a `log_position` floor) table option.

### Discovery / aggregate queries

```sql
SELECT DISTINCT category FROM kdb.records WHERE category IS NOT NULL ORDER BY category
SELECT MAX(log_position) AS max_log_position FROM kdb.records
```

### Deletes

KurrentDB does not provide a per-event delete feed; events are immutable.
Stream-level soft deletes surface via the `deleted` column. Ingestion type is
`append`, not `cdc_with_deletes`.

### Rate limits

KurrentDB Flight SQL imposes no documented request-rate limit. The practical
bound is result-set size and cluster query load — controlled by
`max_records_per_batch` and the connector's per-query gRPC deadline
(`query_timeout_seconds`).

---

## **Field Type Mapping**

| KurrentDB / Flight SQL type | Example columns | Connector type | Notes |
|---|---|---|---|
| BIGINT (int64) | `log_position`, `commit_position`, `stream_revision` | `LongType` | 64-bit; never narrowed. |
| BIGINT (epoch ms) | `created_at` | `TimestampType` | Stored as Unix UTC **milliseconds**; converted to an ISO-8601 UTC timestamp by the connector (the framework's timestamp parser treats a bare int as *seconds*, so conversion happens connector-side). |
| VARCHAR | `stream`, `category`, `schema_name` | `StringType` | UTF-8. |
| VARCHAR (JSON) | `data`, `metadata` | `StringType` | Kept as JSON text; parsed downstream. |
| BLOB (16-byte UUID) | `record_id` → `event_id` | `StringType` | Rendered as a canonical UUID string (hex fallback for non-16-byte values). |
| BOOLEAN | `deleted` | `BooleanType` | |
| null / absent | nullable columns | nullable target type | Missing/`null` → SQL NULL. |

---

## **Known Quirks & Edge Cases**

1. **Single virtual table, many logical tables** — all categories read from
   `kdb.records`; the only difference is the `category = '<name>'` filter and
   the discovered table name.
2. **`schema_name` is the event type** — not a database schema. Named this way
   to match the KurrentDB Flight SQL surface; documented prominently to avoid
   confusion.
3. **`created_at` is epoch milliseconds** — must be divided by 1000 before
   interpreting as a Unix timestamp.
4. **Metadata RPCs are unimplemented** — `GetCatalogs`/`GetDbSchemas`/`GetTables`
   return empty results on KurrentDB v26.x, so object/schema discovery is done
   with queries, not Flight SQL metadata calls. (This is the same gap the
   `kurrent-sqlalchemy` dialect works around for BI tools.)
5. **Admin required** — reading the global log requires an admin user on v26.x.
6. **TLS by default** — self-signed clusters need the CA trusted or
   `tls_skip_verify`.
7. **Unbounded `SELECT *`** — `kdb.records` can be very large; always read with
   `log_position` bounds and a `LIMIT`. The connector enforces both.
8. **Position naming** — KurrentDB Cloud Flight SQL surfaces the global ordering
   column as `log_position`; some older Kurrent documentation refers to the same
   concept as `commit_position`. This connector standardizes on `log_position`
   as the cursor (and also surfaces `commit_position` as a separate column).

---

## **Sources and References**

### Official documentation (highest confidence)

| URL | Used for |
|---|---|
| https://docs.kurrent.io/server/v26.1/features/queries/flightsql.html | Flight SQL endpoint, ADBC client usage, `kdb.records` query surface, auth handshake. |
| https://docs.kurrent.io/server/v26.0/features/queries/ui | Queries and virtual tables (`kdb.records`, categories). |
| https://docs.kurrent.io/server/v26.0/features/indexes/secondary | Secondary indexes over category and event type (DuckDB-backed). |
| https://docs.kurrent.io/cloud/ | KurrentDB Cloud cluster provisioning, networking, IP allowlist. |
| https://github.com/kurrent-io/KurrentDB/releases | v26.1 release notes (Arrow Flight SQL — DB-1970). |
| https://arrow.apache.org/docs/format/FlightSql.html | Arrow Flight SQL protocol. |

### Reference connectors

| Source | Outcome |
|---|---|
| Airbyte / Fivetran / Singer catalogs | No KurrentDB Flight SQL source connector exists. |
| `kurrent-sqlalchemy` (Kurrent SQLAlchemy dialect + Superset engine spec) | Confirmed the `kdb.records` column set, the unimplemented-metadata-RPC behavior, and the TLS-by-default posture. |
| Kurrent → Databricks reference architecture (whitepaper, "Ingesting KurrentDB Events into Databricks via Arrow Flight SQL") | ADBC `AUTHORIZATION_HEADER` auth pattern, `log_position` incremental HWM query, `epoch_ms(created_at)` handling, Bronze raw-event landing shape. |

### Conflict resolution

- **Position column naming**: the whitepaper standardized on `log_position`
  (matching KurrentDB Cloud Flight SQL) over the older `commit_position`
  terminology. This connector follows that — `log_position` is the cursor.
