// Run `npm run demo` from the repository root.

import assert from 'node:assert/strict'
import { tableFromArrays } from 'arrow-typescript'
import { openDatabase, transfer } from 'adbc-typescript'
import { sqlite } from 'adbc-typescript/sqlite'

// Each in-memory SQLite connection has its own database. Set ADBC_DUCKDB_DRIVER
// to run the same transfer into DuckDB through the native driver manager.
const source = await openDatabase(sqlite({ batchSize: 2 }))
let warehouse
try {
  const path = process.env.ADBC_DUCKDB_DRIVER
  if (path) {
    const { duckdb } = await import('adbc-typescript/native')
    warehouse = await openDatabase(duckdb(path))
  }
  const checkout = await source.connect()
  const analytics = await (warehouse ?? source).connect()
  const lastId = 9007199254740992n
  await checkout.ingest(
    'orders',
    tableFromArrays({
      id: [lastId, lastId + 1n, lastId + 2n, lastId + 3n],
      city: ['Paris', 'Berlin', '東京', 'Berlin'],
      cents: [9900n, 1299n, 2400n, 501n],
    }),
  )

  // Publish only after the destination agrees with the requested increment.
  await analytics.setAutoCommit(false)
  try {
    const copied = await transfer(
      checkout,
      'SELECT id, city, cents FROM orders WHERE id > ? ORDER BY id',
      analytics,
      'sales',
      { parameters: tableFromArrays({ lastId: [lastId] }) },
    )
    assert.equal(copied.rowsRead, 3n)
    assert.equal(copied.batchCount, 2)
    const totals = await analytics.query(`
      SELECT city, CAST(SUM(cents) AS BIGINT) AS cents, MAX(id) AS latest
      FROM sales GROUP BY city ORDER BY city
    `)
    assert.deepEqual(totals.toArray(), [
      { city: 'Berlin', cents: 1800n, latest: lastId + 3n },
      { city: '東京', cents: 2400n, latest: lastId + 2n },
    ])
    await analytics.commit()
    console.log(
      'SQLite to ' +
        (warehouse ? 'DuckDB' : 'SQLite') +
        ' | ' +
        copied.rowsRead +
        ' orders | ' +
        copied.batchCount +
        ' Arrow batches',
    )
    for (const row of totals.toArray()) console.log(row.city, String(row.cents), String(row.latest))
  } catch (error) {
    await analytics.rollback()
    throw error
  }
} finally {
  await Promise.all([source.close(), warehouse?.close()])
}
