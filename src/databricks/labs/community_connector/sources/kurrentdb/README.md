# Lakeflow KurrentDB Community Connector

This documentation describes how to configure and use the **KurrentDB** Lakeflow
community connector to ingest events from [KurrentDB](https://kurrent.io)'s Arrow
Flight SQL endpoint into Databricks.

KurrentDB is an append-only event-sourcing database. This connector lands raw
events — the `kdb.records` envelope plus the `data`/`metadata` JSON payloads —
into Databricks, one table per KurrentDB **category**. It is the managed,
serverless equivalent of the "Bronze ingestion" step in the Kurrent → Databricks
medallion reference architecture: typed projection of the JSON payload into
per-event-type columns (Silver) and business aggregates (Gold) are done in your
downstream pipeline.

## Prerequisites

- **KurrentDB v26.1 or later**, reachable from your Databricks compute. v26.1
  introduced Arrow Flight SQL support (DB-1970). KurrentDB Cloud, self-hosted,
  and on-prem clusters all work identically.
- **An admin KurrentDB user** — reading the global event log (the
  `$all`-equivalent surface behind `kdb.records`) requires admin privileges on
  KurrentDB v26.x.
- **Network reachability** from the pipeline's compute to the KurrentDB Flight
  SQL endpoint on port **2113**, including any IP allowlist on the KurrentDB
  side (for KurrentDB Cloud, allowlist your workspace's egress/NAT IP).
- **A Databricks workspace** able to register a Lakeflow community connector and
  run ingestion pipelines.

## Setup

### Required Connection Parameters

Provide the following **connection-level** options. These are the exact names
exposed by the connector.

| Name | Type | Required | Description | Example |
|---|---|---|---|---|
| `host` | string | yes | Host of the KurrentDB Flight SQL endpoint, without scheme or port. | `abc123.mesdb.eventstore.cloud` |
| `port` | string | no | Flight SQL port. Defaults to `2113`. | `2113` |
| `username` | string | yes | KurrentDB username (admin on v26.x). | `admin` |
| `password` | string | yes | Password for the KurrentDB user. **Store as a Databricks secret** rather than inline. | `<DATABRICKS_SECRET>` |
| `use_tls` | string | no | Connect over TLS (`true`/`false`). Defaults to `true`. Set `false` only for a plaintext local cluster. | `true` |
| `tls_skip_verify` | string | no | Skip TLS certificate verification (`true`/`false`). Defaults to `false`. Use only for dev clusters with self-signed certs; prefer trusting the CA in production. | `false` |
| `categories` | string | no | Comma-separated list of categories to expose as tables. When omitted, categories are auto-discovered. | `loanRequest,order` |
| `query_timeout_seconds` | string | no | Per-query gRPC deadline in seconds (best-effort). Defaults to `300`. | `300` |

This connector supports table-specific options, so `externalOptionsAllowList`
**must** be set on the connection. The full, definitive list of supported
table-specific option names is:

`max_records_per_batch,start_position`

### Obtaining the Required Parameters

1. **Identify your KurrentDB Flight SQL host.** For KurrentDB Cloud this is the
   cluster DNS name (e.g. `<cluster-id>.mesdb.eventstore.cloud`). For
   self-hosted, use the cluster's hostname. The Flight SQL port is `2113`.
2. **Use (or create) an admin user.** Reading the global event log requires an
   admin user on KurrentDB v26.x. Store its password in **Databricks Secrets**
   (e.g. `dbutils.secrets.get(scope="kurrentdb", key="password")`) and reference
   the secret as the `password` connection option.
3. **Allowlist your Databricks egress IP** on the KurrentDB side if the cluster
   enforces IP-based access control (KurrentDB Cloud does). For a customer-managed
   VPC this is the NAT Gateway Elastic IP.
4. **(Self-signed TLS)** Either set `GRPC_DEFAULT_SSL_ROOTS_FILE_PATH` to your CA
   bundle on the compute, or set `tls_skip_verify=true` for development.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the
UI:

1. Follow the **Lakeflow Community Connector** flow from the **Add Data** page.
2. Select an existing Lakeflow Community Connector connection for KurrentDB or
   create a new one with the `host`, `username`, and `password` above.
3. Set `externalOptionsAllowList` to `max_records_per_batch,start_position` so
   the table-specific options can be passed through.

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

The connector exposes **one table per KurrentDB category**. A category is the
stream-name prefix before the first dash (e.g. category `loanRequest` for
streams named `loanRequest-<uuid>`). Categories are **auto-discovered** at
runtime via `SELECT DISTINCT category FROM kdb.records`, unless the `categories`
connection option pins an explicit set. Table names use the exact category
casing as stored in KurrentDB.

All category tables share the same schema (the `kdb.records` envelope), the same
primary key, and the same incremental cursor:

| Property | Value |
|---|---|
| Ingestion type | `append` |
| Primary key | `log_position` |
| Incremental cursor | `log_position` (globally unique, monotonically increasing) |

### Schema (every category table)

| Column | Type | Description |
|---|---|---|
| `log_position` | `LongType` | Monotonic 64-bit global position; the cursor and primary key. |
| `commit_position` | `LongType` | Commit position of the event's transaction. |
| `stream` | `StringType` | Stream id (e.g. `loanRequest-<uuid>`). |
| `stream_revision` | `LongType` | 0-based revision within the stream. |
| `category` | `StringType` | Stream category (the table key). |
| `schema_name` | `StringType` | **The event type** (e.g. `LoanRequested`). KurrentDB calls this `schema_name`. |
| `event_id` | `StringType` | The event UUID (from the binary `record_id`). |
| `created_at` | `TimestampType` | Event creation time (converted from Unix UTC ms). |
| `deleted` | `BooleanType` | Stream soft-delete tombstone flag. |
| `data` | `StringType` | Event payload as JSON text. |
| `metadata` | `StringType` | Event metadata as JSON text. |

> **`data` is intentionally left as JSON text.** Payload shape varies per event
> type and evolves over time, so typed projection belongs downstream. Parse it
> in your Silver layer with `from_json` against a per-`schema_name` schema.

### Incremental behavior

`log_position` is unique and strictly increasing, so reads are exact: each
microbatch selects `log_position > <last>` ordered ascending with a server-side
`LIMIT`, and checkpoints the batch's max `log_position`. No duplicates, no gaps,
no client-side truncation. The connector captures the maximum `log_position`
once per run (the "ceiling") and never reads past it, so `Trigger.AvailableNow`
always converges even while new events are being written.

### Deletes

Events are immutable; KurrentDB exposes no per-event delete feed. Stream-level
soft deletes surface via the `deleted` column. Ingestion is `append`, not
`cdc_with_deletes`.

## Table Configurations

### Source & Destination

These are set directly under each `table` object in the pipeline spec:

| Option | Required | Description |
|---|---|---|
| `source_table` | Yes | The KurrentDB category to ingest (e.g. `loanRequest`). |
| `destination_catalog` | No | Target catalog (defaults to pipeline's default). |
| `destination_schema` | No | Target schema (defaults to pipeline's default). |
| `destination_table` | No | Target table name (defaults to `source_table`). |

### Common `table_configuration` options

| Option | Required | Description |
|---|---|---|
| `scd_type` | No | Not applicable — KurrentDB tables are `APPEND_ONLY`, which does not support `scd_type`. |
| `primary_keys` | No | Columns to override the connector's default primary key (`log_position`). |
| `sequence_by` | No | Column used to order records. Defaults to the `log_position` cursor. |

### Source-specific `table_configuration` options

All source-specific options are passed via `table_configuration` and must also
be listed in the connection's `externalOptionsAllowList`.

| Option | Type | Default | Description |
|---|---|---|---|
| `max_records_per_batch` | integer | `50000` | Server-side `LIMIT` applied per microbatch. Bounds the Spark microbatch size. |
| `start_position` | integer (`log_position`) | none (from the beginning of the log) | Initial `log_position` floor used on the very first run when there is no checkpoint yet. Set this to skip historical events and start near the tail. |

## Data Type Mapping

| KurrentDB / Flight SQL type | Example columns | Connector Spark type | Notes |
|---|---|---|---|
| BIGINT | `log_position`, `commit_position`, `stream_revision` | `LongType` | 64-bit; never narrowed. |
| BIGINT (epoch ms) | `created_at` | `TimestampType` | Stored as Unix UTC milliseconds; the connector converts to a UTC timestamp. |
| VARCHAR | `stream`, `category`, `schema_name` | `StringType` | UTF-8. |
| VARCHAR (JSON) | `data`, `metadata` | `StringType` | Kept as JSON text; parse downstream. |
| BLOB (UUID) | `record_id` → `event_id` | `StringType` | Canonical UUID string. |
| BOOLEAN | `deleted` | `BooleanType` | |
| null / absent | nullable columns | nullable target type | Missing/`null` → SQL NULL. |

## How to Run

### Step 1: Clone/Copy the Source Connector Code

Follow the Lakeflow Community Connector UI, which guides you through setting up a
pipeline using the selected KurrentDB connector code.

### Step 2: Configure Your Pipeline

Configure a `pipeline_spec` that references a Unity Catalog connection using this
connector and one or more categories to ingest.

```json
{
  "pipeline_spec": {
    "connection_name": "kurrentdb_connection",
    "object": [
      {
        "table": {
          "source_table": "loanRequest"
        }
      },
      {
        "table": {
          "source_table": "order",
          "table_configuration": {
            "max_records_per_batch": "20000",
            "start_position": "0"
          }
        }
      }
    ]
  }
}
```

- `connection_name` must point to the UC connection configured with your
  KurrentDB `host`, `username`, and `password`.
- `source_table` must be a KurrentDB category (auto-discovered, or one of the
  `categories` you pinned on the connection). Use the exact category casing.
- Source-specific options go inside `table_configuration` and must be allowed via
  the connection's `externalOptionsAllowList`.

### Step 3: Run and Schedule the Pipeline

Run the pipeline with your standard Lakeflow / Databricks orchestration.

#### Best Practices

- **Start small**: ingest one category first to validate connectivity and
  credentials, then add more.
- **Bound the first run**: on a large existing log, set `start_position` to start
  near the tail rather than replaying all history on the first run, or use a
  smaller `max_records_per_batch` so the initial backfill proceeds in bounded
  microbatches.
- **Tune `max_records_per_batch`**: lower it if the Spark driver is memory-
  pressured on wide payloads; raise it to reduce round trips on high-volume
  categories.
- **Set appropriate schedules**: KurrentDB remains the system of record; the
  Databricks tables are derived state, rebuildable by replaying `kdb.records`.

#### Troubleshooting

**Common Issues:**

- **TLS / certificate errors**: the cluster uses a self-signed cert. Trust the CA
  (`GRPC_DEFAULT_SSL_ROOTS_FILE_PATH`) or set `tls_skip_verify=true` for dev.
- **Connection refused / timeout**: verify network reachability to port `2113`
  and that your Databricks egress IP is on the KurrentDB allowlist.
- **Permission / empty reads**: confirm the user is an admin (required to read
  the global log on v26.x).
- **No tables discovered**: the log may be empty, or `category` is null for your
  streams. Pin categories explicitly via the `categories` connection option if
  needed.
- **First run pulls the entire history**: set `start_position` to a recent
  `log_position` to start near the tail.

## References

- Connector implementation: `src/databricks/labs/community_connector/sources/kurrentdb/kurrentdb.py`
- Connector specification: `src/databricks/labs/community_connector/sources/kurrentdb/connector_spec.yaml`
- Connector API documentation: `src/databricks/labs/community_connector/sources/kurrentdb/kurrentdb_api_doc.md`
- Official KurrentDB documentation:
  - KurrentDB Flight SQL reference: `https://docs.kurrent.io/server/v26.1/features/queries/flightsql.html`
  - KurrentDB queries and virtual tables: `https://docs.kurrent.io/server/v26.0/features/queries/ui`
  - KurrentDB Cloud: `https://docs.kurrent.io/cloud/`
- Arrow Flight SQL specification: `https://arrow.apache.org/docs/format/FlightSql.html`
