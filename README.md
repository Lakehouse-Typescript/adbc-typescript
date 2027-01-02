# ADBC TypeScript - Stream SQL results as Apache Arrow record batches

Move data between databases as [Arrow](https://github.com/Lakehouse-Typescript/arrow-typescript) record batches. Query SQLite, a Flight SQL service or a native [ADBC](https://arrow.apache.org/adbc/) driver through the same TypeScript API. Keep 64-bit identifiers exact and check the destination before you commit.

Node.js 22.18+ for core · Node.js 24.16+ for embedded SQLite · ESM · [Quick start](#run-a-transfer) · [Install from source](#install-from-source) · [Check the copy by key](#check-the-copy-by-key) · [Driver support](https://github.com/Lakehouse-Typescript/adbc-typescript/blob/main/FEATURES.md) · [Transfer example](examples/demo.mjs) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Run a transfer

With Node.js 24.16 or newer, run `npm ci` and `npm run demo`. The demo copies only the orders after a saved ID, checks the totals in a second database and commits the result. It uses two in-memory SQLite connections by default.

```text
SQLite to SQLite | 3 orders | 2 Arrow batches
Berlin 1800 9007199254740995
東京 2400 9007199254740994
```

Set `ADBC_DUCKDB_DRIVER` to the path of a DuckDB library with the ADBC entry point and run the same demo to write to DuckDB.

## Copy a query result

The core and SQLite adapter use `arrow-typescript` and Node's [built-in SQLite](https://nodejs.org/api/sqlite.html). Run this as an ES module in a project with `adbc-typescript` and `arrow-typescript` installed.

```ts
import { tableFromArrays } from 'arrow-typescript'
import { openDatabase, transfer } from 'adbc-typescript'
import { sqlite } from 'adbc-typescript/sqlite'

const db = await openDatabase(sqlite({ batchSize: 1024 }))
try {
  const source = await db.connect()
  const target = await db.connect()
  await source.ingest('orders', tableFromArrays({
    id: [9007199254740993n, 9007199254740994n],
    cents: [1800n, 2400n],
  }))

  const result = await transfer(source,
    'SELECT * FROM orders WHERE cents >= ?', target, 'sales',
    { parameters: tableFromArrays({ minimum: [2000n] }) })
  console.log(result) // { rowsRead: 1n, rowsAffected: 1n, batchCount: 1 }
  console.log((await target.query('SELECT * FROM sales')).toArray())
  // [{ id: 9007199254740994n, cents: 2400n }]
} finally {
  await db.close()
}
```

`transfer` takes two independent connections. It forwards the source schema and pulls batches as the destination requests them. By default it creates the destination table. Pass `mode: IngestMode.Append` to add rows to an existing table. [Compare ingestion and memory use across drivers](FEATURES.md#moving-data).

## Choose a connection

| Source or destination | Import from | Factory | Additional packages |
| --- | --- | --- | --- |
| Embedded SQLite | `adbc-typescript/sqlite` | `sqlite({ filename: 'orders.db' })` | Included in Node.js 24.16+ |
| Flight SQL | `adbc-typescript/flightsql` | `flightSql('127.0.0.1:32010')` | `arrow-flight` |
| DuckDB | `adbc-typescript/native` | `duckdb(driverPath, 'sales.duckdb')` | `@apache-arrow/adbc-driver-manager`, `apache-arrow` |
| PostgreSQL | `adbc-typescript/native` | `postgresql(uri, driverPath)` | Same native packages |
| Other native ADBC drivers | `adbc-typescript/native` | `native({ driver: driverPath })` | Same native packages |

Pass the factory result to `openDatabase`. Native connections also need the database's ADBC driver library. See [native setup and verification](FEATURES.md#native-drivers).

## Read one batch at a time

Use `query` to collect a table or `queryStream` to process each batch as it arrives. Each connection runs one operation at a time. Finishing the loop or breaking early releases the reader for the next query.

```ts
const reader = await source.queryStream('SELECT * FROM orders ORDER BY id', {
  signal: AbortSignal.timeout(10_000),
})
for await (const batch of reader) {
  console.log(batch.numRows, batch.getChild('id')?.get(0))
}
```

## Share a query over Flight SQL

`db.report(sql)` opens an independent session for each schema request and reader. With current builds of [arrow-flight](https://github.com/Lakehouse-Typescript/arrow-flight) and `adbc-typescript`, serve the same query to concurrent TypeScript and Python clients. Use a file-backed SQLite database so the sessions see the same tables.

```ts
import { openDatabase } from 'adbc-typescript'
import { sqlite } from 'adbc-typescript/sqlite'
import { FlightServer, flightSqlQueryService } from 'arrow-flight'

const db = await openDatabase(sqlite({ filename: 'orders.db', readOnly: true }))
const sql = 'SELECT id FROM orders ORDER BY id'
const server = new FlightServer(flightSqlQueryService(new Map([[sql, db.report(sql)]])))
const port = await server.start('127.0.0.1:0')
console.log('Listening on port', port)
```

Call `await server.close()` and then `await db.close()` at shutdown. See [declaring expression types](FEATURES.md#repeatable-reports) and [streaming directly into an ADBC table](https://github.com/Lakehouse-Typescript/arrow-flight/blob/main/docs/flight-sql.md#stream-an-adbc-report).

## Check the copy by key

Keep the source and destination queries in the same order. The [LakeFlow comparison guide](https://github.com/Lakehouse-Typescript/lakeflow-typescript/blob/main/docs/diff.md) reads one row per batch and reports which keyed values changed. Use it to check individual orders alongside the transfer totals.

[Parameters, transactions and errors](FEATURES.md#session-lifetime) · [Driver capabilities](FEATURES.md#driver-capabilities) · [Run the checks](FEATURES.md#verification)

## Install from source

Run these commands from the repository root to test the package in a temporary project. The final command prints `openDatabase`, confirming that the installed package exports it.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
(cd "$app" && node --input-type=module -e "import { openDatabase } from 'adbc-typescript'; console.log(openDatabase.name)")
```
