import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import test from 'node:test'
import { tableFromArrays } from 'arrow-typescript'
import { sqlite } from 'adbc-typescript/sqlite'
import { openDatabase, transfer, StatusCode } from 'adbc-typescript'
import { duckdb, native, postgresql } from 'adbc-typescript/native'

const drivers = []
const { ADBC_DUCKDB_DRIVER, ADBC_SQLITE_DRIVER, ADBC_POSTGRES_DRIVER, ADBC_POSTGRES_URI } = process.env
if (ADBC_SQLITE_DRIVER) drivers.push(['SQLite', native({ driver: ADBC_SQLITE_DRIVER })])
if (ADBC_DUCKDB_DRIVER) drivers.push(['DuckDB', duckdb(ADBC_DUCKDB_DRIVER)])
if (ADBC_POSTGRES_URI) drivers.push(['PostgreSQL', postgresql(ADBC_POSTGRES_URI, ADBC_POSTGRES_DRIVER)])
assert.ok(drivers.length, 'Set ADBC_SQLITE_DRIVER, ADBC_DUCKDB_DRIVER or ADBC_POSTGRES_URI')
for (const [name, driver] of drivers) {
  test(name + ' reads exact Arrow batches, rolls back and releases cursors', async (t) => {
    const db = await openDatabase(driver)
    t.after(() => db.close())
    const connection = await db.connect()
    const table = 'measurements_' + randomUUID().replaceAll('-', '')
    const data = tableFromArrays({
      id: [-9223372036854775808n, 9007199254740993n, 9223372036854775807n],
      note: ['', null, '温度'],
    })
    try {
      assert.equal(await connection.ingest(table, data), 3n)
      const sql = 'SELECT id, note FROM ' + table + ' ORDER BY id'
      const reader = await connection.queryStream(sql)
      assert.deepEqual(
        reader.schema.fields.map((f) => f.name),
        ['id', 'note'],
      )
      assert.deepEqual((await reader.readAll()).toArray(), data.toArray())
      const early = await connection.queryStream(sql)
      await early.close()
      await connection.setAutoCommit(false)
      await connection.execute('DELETE FROM ' + table)
      await connection.rollback()
      await connection.setAutoCommit(true)
      assert.deepEqual((await connection.query(sql)).toArray(), data.toArray())
      const empty = await connection.query(sql + ' LIMIT 0')
      assert.equal(empty.numRows, 0)
      assert.deepEqual(
        empty.schema.fields.map((f) => f.name),
        ['id', 'note'],
      )
      assert.equal((await connection.getTableSchema(table)).fields.length, 2)
      assert.ok((await connection.getTableTypes()).numRows > 0)
      assert.ok((await connection.getInfo()).numRows > 0)
      assert.equal((await connection.getInfo([])).numRows, 0)
      assert.ok((await connection.getObjects({ tableName: table })).numRows > 0)
      if (name === 'DuckDB') {
        // Releases with table-type filtering can supply rows here directly.
        try {
          await connection.getObjects({ tableName: table, tableType: ['table'] })
        } catch (error) {
          assert.equal(error.code, StatusCode.InvalidArgument)
        }
      }
    } finally {
      if (!connection.autoCommit) await connection.rollback().catch(() => {})
      await connection.execute('DROP TABLE IF EXISTS ' + table)
      if (!connection.autoCommit) await connection.commit()
    }
  })
}

if (ADBC_DUCKDB_DRIVER && ADBC_POSTGRES_URI) {
  test('PostgreSQL to DuckDB to embedded SQLite preserves adjacent wide IDs and nulls', async (t) => {
    const connections = []
    for (const driver of [
      postgresql(ADBC_POSTGRES_URI, ADBC_POSTGRES_DRIVER),
      duckdb(ADBC_DUCKDB_DRIVER),
      sqlite({ batchSize: 127 }),
    ]) {
      const db = await openDatabase(driver)
      t.after(() => db.close())
      connections.push(await db.connect())
    }
    const [pg, duck, local] = connections
    const table = 'handoff_' + randomUUID().replaceAll('-', '')
    const ids = Array.from({ length: 4097 }, (_, i) => 9007199254740992n + BigInt(i))
    const rows = tableFromArrays({
      id: ids,
      note: ids.map((_, i) => (i % 3 === 0 ? null : i % 2 === 0 ? '北' : '')),
    })
    const sql = 'SELECT id, note FROM ' + table + ' ORDER BY id'
    try {
      await pg.ingest(table, rows)
      for (const [source, target] of [
        [pg, duck],
        [duck, local],
      ]) {
        const copied = await transfer(source, sql, target, table)
        assert.equal(copied.rowsRead, 4097n)
        assert.ok(copied.batchCount > 0)
        assert.deepEqual((await target.query(sql)).toArray(), rows.toArray())
      }
      assert.equal((await local.query(sql)).batches.length, 33)
    } finally {
      await pg.execute('DROP TABLE IF EXISTS ' + table)
    }
  })
}
