# Driver guide

[Project overview](README.md) · [Quick start](README.md#run-a-transfer)

[Driver capabilities](#driver-capabilities) · [Moving data](#moving-data) · [Session lifetime](#session-lifetime) · [Repeatable reports](#repeatable-reports) · [Embedded SQLite](#embedded-sqlite) · [Flight SQL](#flight-sql) · [Native drivers](#native-drivers) · [Verification](#verification)

The core exposes an [ADBC](https://arrow.apache.org/adbc/)-style database, connection, statement and reader. The SQLite and Flight SQL adapters implement this interface directly. The native adapter uses the [Apache Arrow ADBC driver manager](https://arrow.apache.org/adbc/current/javascript/quickstart.html).

## Driver capabilities

| Operation | Embedded SQLite | Flight SQL | Native driver manager |
| --- | --- | --- | --- |
| SQL results | Arrow batches or table | All returned endpoints | Arrow batches or table |
| Updates and parameter batches | Positional slots | Prepared statements | Driver SQL syntax |
| Reusable server or engine preparation | `prepare`, `parameterSchema`, `schema` | `prepare`, `parameterSchema`, `schema` | Bind inputs per call |
| Substrait | SQL text | Versioned plan bytes, prepared plans | SQL text |
| Ingestion | Savepoint per write | Flight SQL statement ingestion | Driver ingestion |
| Transactions | Manual and autocommit | Transaction handles | Driver transactions |
| Metadata | Info, objects, table types and schema | Table types | Info, objects, table types and schema |
| Partition delivery | Query stream | `partitions` and `readPartition` | Query stream |

The selected server or native driver determines which operations it implements. The TypeScript driver interface also provides optional hooks for statistics. For an unconfigured hook, handle `AdbcError` with `StatusCode.NotImplemented`.

## Moving data

`ingest(name, input, options)` and parameter binding accept an Arrow record batch, a table or an iterable of batches paired with its schema as `{ schema, batches }`. Supplying the schema also describes empty streams. Every batch must match it.

| Ingest mode | Destination |
| --- | --- |
| `IngestMode.Create` | Create a new table. This is the default. |
| `IngestMode.Append` | Insert into an existing table. |
| `IngestMode.CreateAppend` | Create the table if needed, then append. |
| `IngestMode.Replace` | Recreate the table with the input schema and rows. |

`transfer(from, query, to, name, options)` sends `parameters` to the source and the ingest options to the destination. Both operations share the optional abort signal. The result reports `rowsRead` and `rowsAffected` as bigint and `batchCount` as a number. A row count of `-1n` means unknown. The source reader closes when the transfer ends, including on cancellation or a destination error.

SQLite reports the rows directly changed by each insert. For example, if you replay 100 rows into a table with a unique key and `ON CONFLICT IGNORE` and 23 keys already exist, the transfer returns `rowsRead: 100n` and `rowsAffected: 77n`. A second replay returns `rowsAffected: 0n`.

SQLite and Flight SQL accept input a batch at a time. The native adapter collects parameter and ingestion batches into an Apache Arrow JS table before the write. It converts query results one batch at a time through Arrow IPC. Use a bounded query or divide the transfer into increments when sizing native writes.

## Session lifetime

- `db.connect()` opens an independent session. Use a separate connection for each active reader. A database close releases its connections, statements and readers.
- `connection.prepare(sql)` returns a statement. `stmt.bind(table)` keeps an input for subsequent calls. `stmt.query({ parameters })` supplies a per-call override. Each input row supplies one set of parameters in column order. Reuse a table for repeated calls or supply a fresh stream for each pass.
- Use `query` for result columns and `execute` for an affected-row count. `reader.readAll()` collects the remaining batches. Call `reader.close()` when leaving a reader before iteration begins.
- Sessions start in autocommit mode. Call `setAutoCommit(false)` before a unit of work, then `commit()` or `rollback()`. Manual mode continues until `setAutoCommit(true)`, which commits outstanding work. The [demo](examples/demo.mjs) checks its destination inside the transaction.
- `AdbcError.code` carries a numeric `StatusCode`. Inspect `cause`, `vendorCode` and `sqlState` for driver details when available. A supplied `AbortSignal` maps cancellation and deadlines to `Cancelled` and `Timeout`. SQLite checks cancellation between synchronous work units. Flight forwards the signal to RPCs.

## Repeatable reports

`db.report(query)` accepts SQL or a versioned Substrait plan. `report.schema()` requests statement metadata. `report.queryStream()` opens an independent connection and keeps it until the reader finishes, closes or is cancelled. Use `connection.statement(query)` for session-local data or an active transaction. One such statement serves one reader at a time.

For computed columns or drivers that need an explicit result schema, supply it once. Discovery returns that schema immediately. Retrieval checks the result against it and reports `StatusCode.InvalidData` on a mismatch.

```ts
import { field, schema } from 'arrow-typescript'

const report = db.report('SELECT count(*) AS n FROM orders', {
  schema: schema([field('n', 'int64')]),
})
const reader = await report.queryStream()
console.log((await reader.readAll()).toArray())
```

SQLite describes declared columns by their SQL types, even in an empty result. Expressions such as `count(*)` appear as Arrow `null` during metadata discovery. An ordinary query infers expression types from values, so empty and all-null samples keep the `null` type. A declared report supplies the column types for empty results and leading nulls, including when the first non-null value arrives in a later batch.

## Embedded SQLite

Use Node.js 24.16 or newer for embedded SQLite. A one-time in-memory probe checks text containing zero bytes, empty blobs and numbered parameter binding before opening your database. Each `sqlite()` connection starts with a private in-memory database. Set `filename` for persistence and `readOnly: true` for read access. SQLite accepts one SQL statement per call. Use `?` or numbered `?NNN` parameters and give result columns distinct names. Use connection methods for transaction control.

`batchSize` defaults to 1,024 rows. For expressions with dynamic types, the reader samples whole batches until it resolves the types or reaches `inferenceRows` (default 1,024). The resulting Arrow schema stays fixed. Use SQL casts or increase the lookahead for columns with long runs of initial nulls. SQLite reports unknown parameter types as Arrow null fields.

Prepared reads pick up reordered and added columns after a table replacement. A single result stream keeps one layout across parameter sets. If a concurrent replacement changes that layout, the reader reports `StatusCode.InvalidData` and a SQLite transfer rolls back its write.

SQL integers map to signed 64-bit bigint. Tables created by ingestion can also preserve narrower integers, booleans, floats, text, binary, fixed-precision decimals and timestamps with UTC or unspecified timezone. Decimal storage uses the unscaled integer as text. Timestamp storage uses integer ticks. Use signed 64-bit values or strings for identifiers. Embedded metadata describes attached catalogs, tables, views, columns and primary keys.

## Flight SQL

`flightSql(address, options)` accepts [arrow-flight](https://github.com/Lakehouse-Typescript/arrow-flight) client options. Supply SQL or a Substrait query shaped as `{ plan: Uint8Array, version: string }`. Prepare Substrait updates before calling `execute`. Prepared handles follow the active transaction, including replacements returned by parameter binding.

Closing an unread query asks the Flight service to release its pending ticket. Partition readers borrow their tickets, so closing an unread reader keeps the token available.

A partition token encodes one [Flight endpoint](https://arrow.apache.org/docs/format/Flight.html#location-uris) with its Arrow schema. Keep the session and transaction available for server-scoped tickets. Use partition data from a trusted service, since it can direct the client to a remote gRPC or HTTP location.

```ts
const stmt = connection.statement('SELECT * FROM sales')
try {
  const { partitions } = await stmt.partitions()
  for (const token of partitions) {
    const reader = await connection.readPartition(token)
    for await (const batch of reader) console.log(batch.numRows)
  }
} finally {
  await stmt.close()
}
```

## Native drivers

Install `@apache-arrow/adbc-driver-manager` and `apache-arrow` alongside the core packages. Choose a [native ADBC driver](https://arrow.apache.org/adbc/current/driver/index.html) for your platform. `native(options)` accepts the driver's manager connection options. `duckdb(driverPath, path?)` selects `duckdb_adbc_init`. `postgresql(uri, driver?)` defaults to the registered name `postgresql`.

For local verification set one or more of `ADBC_SQLITE_DRIVER`, `ADBC_DUCKDB_DRIVER` or `ADBC_POSTGRES_URI`. For PostgreSQL, set `ADBC_POSTGRES_DRIVER` when using a library path. Use a test database where the account can create and drop tables. The test creates a uniquely named table and removes it afterward.

## Verification

| Command | What it checks |
| --- | --- |
| `npm ci` | Installs the locked development dependencies. |
| `npm run demo` | Copies a filtered order stream, verifies totals and commits. |
| `npm test` | Exercises SQLite, lifecycle handling and live loopback Flight SQL. |
| `npm run typecheck` | Checks the source types. |
| `npm run test:package` | Installs a tarball, runs SQLite with core dependencies, then compiles and runs a strict TypeScript consumer with the optional adapters. |
| `npm run test:native` | Exercises the native drivers selected above. |
| `npm run benchmark` | Compares local ingestion, prepared inserts, gathering and a direct SQLite loop. |

### Metadata filters and empty tables

Omit the info-code list to request all available values. Pass an empty list for an empty table with the same schema. Object discovery accepts depths 0 through 3. The embedded SQLite adapter reads declared column types for empty typed tables. The native SQLite driver can infer integer fields for an empty result, then refine those types once the table has rows.
