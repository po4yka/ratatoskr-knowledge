# Service foundation

The configuration, listeners, readiness, schema and telemetry of the Knowledge process.

## Configuration

- One typed tree is loaded from defaults and `RATATOSKR__` environment variables. An unknown key or an invalid value
  stops the startup before a listener binds. The report names the key and the rule and never the value.
- The limits for database acquisition, provider calls, source context, raw responses, shutdown and stored blobs are all
  finite.
- `RATATOSKR__INGEST__ACK_WAIT_SECONDS` loads only as 120 and `RATATOSKR__CHANNEL_RECAP__ACK_WAIT_SECONDS` only as 30,
  because Edge fixes both values in its durables. A refusal names the key, the required value and the Edge durable table.

## Listeners

| Listener | Default | Routes |
|---|---|---|
| API | `127.0.0.1:8091` | `GET /v1/capabilities`, `GET /internal/search`, the two [analysis routes](analysis-read.md), `POST /internal/user-content/command`, the three [user content lists](user-content.md), `GET /internal/model-usage` ([model usage](model-usage.md)), the [question routes](library-questions.md#routes), and the [recap result route](channel-digest-recap-analysis.md) when its secret is configured |
| Operator | `127.0.0.1:9081` | `/live`, `/ready`, `/metrics`, `/version` |

- Both addresses must be loopback and must differ. A wrong API address is refused with a message that names
  `RATATOSKR__API__LISTEN_ADDRESS`.
- The capability document has `library.search` and `library.read_state`, and `library.ask` when
  [questions](library-questions.md#configuration) are enabled.
- A route of one listener answers 404 on the other.
- Operator responses must not be cached.

## Readiness

- `/live` succeeds from the start until the process ends.
- `/ready` is 503 until the blob storage and PostgreSQL are ready and both listeners are bound, and again after the
  drain starts.
- With the channel recap enabled, `/ready` depends on its bus connection and durable. It does not depend on the digest
  source.
- The gauge `knowledge_channel_recap_source_up` shows whether the digest source is reachable. While it is 0, the recap
  worker pulls no command and the commands wait on the durable. Each change is logged once.
- The gauge `ratatoskr_knowledge_outbox_undeliverable` counts the outgoing facts that the relay gave up, because the broker never
  takes them. It is read every 30 seconds, also while the bus is down, and it is absent until the first read and when
  neither the ingest nor the channel recap is enabled. It does not change `/ready`.

## Schema and database role

- `schema.sql` is the one idempotent definition of all `knowledge.*` objects. Applying it twice to a fresh PostgreSQL 17
  database gives each object once and changes no other schema.
- The service applies it at each start, and so does each operator job, next to the running service. When the schema is
  there, this waits for no transaction that writes and locks no table against writers: an index is created only after a
  look at the catalogue. A table or an index that is missing is still created, and a new index locks its table until the
  whole file is applied.
- There are no migration files, no migration tool, no write to another schema and no foreign key to another service. The
  connection pool is finite.
- `deploy/postgres/role.sql` creates the role `ratatoskr_knowledge` without superuser rights, grants it connect and create
  on the database `ratatoskr` and usage, never create, on the schema `public`, and installs the `vector` extension. An
  administrator runs it. After it the schema applies as the service role, also when `public` has no other right.
- The shipped operator example names that database and role.

## Telemetry

- Telemetry holds operation names, states, outcomes, durations, attempt counts and safe identifiers.
- It never holds prompt text, source blocks, raw responses, credentials, database URLs or file paths. A failed validation
  is reported by its class only.
