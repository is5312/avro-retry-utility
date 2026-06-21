# AVRO Retry Utility

Java utility that reads AVRO-encoded Kafka messages parked in the
`job_msg_retry` Postgres table (after a consumer deserialization failure),
decodes them via Confluent Schema Registry, and writes each decoded
record to its own JSON file so they can be re-uploaded into a workflow
process. The source table is never mutated.

## How it works

`byte_message` is assumed to be in **Confluent wire format**:

```
[ 0x00 magic ][ 4-byte BE schema id ][ Avro binary payload ]
```

For each row:
1. Read the magic byte + schema id.
2. Fetch the Avro schema from Schema Registry (cached by id).
3. Decode the binary payload with `GenericDatumReader`.
4. Re-encode the record as JSON with Avro's `JsonEncoder`.
5. Write the JSON to `<output.dir>/<id>.json` (overwriting any file with
   the same id). The file contains only the deserialized payload — no
   wrapping metadata — so it can be uploaded directly to a downstream
   workflow.

Rows are pulled in id-ordered batches so a poison row never blocks
subsequent rows; failures are logged and the run continues.

## Build

Requires JDK 17+ and the Gradle wrapper (or any local Gradle 8.x).

```bash
./gradlew clean shadowJar
# Produces: build/libs/avro-retry-utility-1.0.0-all.jar
```

## Configure

Edit `src/main/resources/application.properties`, or override at runtime
with an external file:

```bash
java -Dconfig=/etc/avro-retry/app.properties \
     -jar build/libs/avro-retry-utility-1.0.0-all.jar
```

Or with individual JVM flags / env vars (env names are UPPER_SNAKE_CASE):

```bash
DB_URL=jdbc:postgresql://db.internal:5432/orders \
DB_USER=app \
DB_PASSWORD='***' \
SCHEMA_REGISTRY_URL=https://schema-registry.internal:8081 \
java -jar build/libs/avro-retry-utility-1.0.0-all.jar
```

### Key settings

| Key | Description |
|---|---|
| `db.url` / `db.user` / `db.password` | Postgres JDBC connection |
| `db.schema` / `db.table` | Defaults `public` / `job_msg_retry` |
| `schema.registry.url` | Confluent Schema Registry endpoint |
| `schema.registry.basic.auth.user.info` | `user:password` for SR basic auth |
| `batch.size` | Rows fetched per batch (default 500) |
| `filter.where` | Optional extra `WHERE` clause (no leading `WHERE`) |
| `dry.run` | If `true`, log JSON but skip writing files |
| `json.pretty` | Pretty-print JSON output |
| `output.dir` | Directory for per-record `<id>.json` files (default `./output/retry-records`) |

## Dry-run first

Always sanity-check on a sample before writing files:

```bash
java -Ddry.run=true \
     -Dfilter.where="type = 'order-created'" \
     -Dbatch.size=50 \
     -jar build/libs/avro-retry-utility-1.0.0-all.jar
```

## Exit codes

| Code | Meaning |
|---|---|
| 0 | All rows processed successfully (or none matched). |
| 1 | Fatal error (DB unreachable, SR unreachable, bad config). |
| 2 | Run completed but one or more rows failed deserialization. |

## Operational notes

* The utility is **read-only against the database** — it only `SELECT`s
  from `job_msg_retry`. Re-running is safe: each row's output file is
  simply overwritten.
* Schema Registry calls are cached per id in-process; the registry must
  be reachable from wherever you run this.
* Output files are written as UTF-8 JSON, one per row, named `<id>.json`
  in `output.dir`. Stale files from prior runs are not pruned — clear
  the directory yourself if you need a clean drop.
