# AVRO Retry Utility

Java utility that reads AVRO-encoded Kafka messages parked in the
`job_msg_retry` Postgres table (after a consumer deserialization failure),
decodes them via Confluent Schema Registry, and overwrites `byte_message`
with the UTF-8 JSON representation so they can be reprocessed.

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
5. `UPDATE job_msg_retry SET byte_message = <json-bytes> WHERE id = ?`.

Rows are processed in id-ordered batches; each batch is its own
transaction, so a poison row never rolls back successful conversions.

## Build

Requires JDK 11+ and the Gradle wrapper (or any local Gradle 8.x).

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
| `batch.size` | Rows fetched + updated per transaction (default 500) |
| `filter.where` | Optional extra `WHERE` clause (no leading `WHERE`) |
| `dry.run` | If `true`, log JSON but skip updates |
| `json.pretty` | Pretty-print JSON output |

## Dry-run first

Always sanity-check on a sample before mutating production data:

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

* The utility is **idempotent on schema id**: once a row's bytes are
  overwritten with JSON they no longer start with `0x00` + a valid id, so
  re-running will fail those rows fast. Use `filter.where` to scope reruns
  to rows that have not yet been converted (e.g. add a `converted_at`
  column in a follow-up if you need stronger tracking).
* Schema Registry calls are cached per id in-process; the registry must
  be reachable from wherever you run this.
* `byte_message` ends up as UTF-8 JSON bytes in the same `bytea` column.
  Downstream consumers must be updated to expect JSON for converted rows.
