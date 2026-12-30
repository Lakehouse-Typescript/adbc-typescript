import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import { field, schema, tableFromArrays } from 'arrow-typescript'
import { openDatabase, StatusCode } from 'adbc-typescript'
import { sqlite } from 'adbc-typescript/sqlite'

const ids = schema([field('id', 'int64')])

async function fixture(t) {
  const directory = await mkdtemp(join(tmpdir(), 'adbc-report-'))
  const db = await openDatabase(sqlite({ filename: join(directory, 'db'), batchSize: 1, inferenceRows: 1 }))
  t.after(async () => {
    await db.close()
    await rm(directory, { recursive: true, force: true })
  })
  const c = await db.connect()
  await c.execute('CREATE TABLE orders (id INTEGER)')
  return { db, c }
}

test('report metadata prepares a returning statement without executing writes', async (t) => {
  const { db, c } = await fixture(t)
  const report = db.report('INSERT INTO orders VALUES (9007199254740993) RETURNING id')
  assert.deepEqual(await report.schema(), ids)
  assert.deepEqual(await report.schema(), ids)
  assert.equal((await c.query('SELECT id FROM orders')).numRows, 0)
  const rows = await (await report.queryStream()).readAll()
  assert.deepEqual(rows.toArray(), [{ id: 9007199254740993n }])
  assert.deepEqual((await c.query('SELECT id FROM orders')).toArray(), rows.toArray())
})

test('report cursors can overlap and each holds its own SQLite connection', async (t) => {
  const { db, c } = await fixture(t)
  await c.execute('INSERT INTO orders VALUES (-9223372036854775808), (9223372036854775807)')
  const report = db.report('SELECT id FROM orders ORDER BY id')
  const [a, b] = await Promise.all([report.queryStream(), report.queryStream()])
  assert.deepEqual((await a.next()).value.toArray(), [{ id: -(1n << 63n) }])
  assert.deepEqual(await report.schema(), ids)
  await a.close()
  assert.equal((await a.next()).done, true)
  assert.deepEqual((await b.readAll()).toArray(), [{ id: -(1n << 63n) }, { id: (1n << 63n) - 1n }])
  assert.equal((await b.next()).done, true)
  await c.execute('DROP TABLE orders')
  await c.execute('CREATE TABLE orders (id TEXT)')
  assert.deepEqual(await report.schema(), schema([field('id', 'utf8')]))
  const empty = await (await report.queryStream()).readAll()
  assert.deepEqual(empty.schema, await report.schema())
  assert.equal(empty.numRows, 0)
})

test('declared expressions keep a stable type through empty and leading-null batches', async (t) => {
  const { db, c } = await fixture(t)
  const sql = 'SELECT id + 1 AS id FROM orders ORDER BY id'
  assert.deepEqual(await db.report(sql).schema(), schema([field('id', 'null')]))
  const report = db.report(sql, { schema: ids })
  const empty = await (await report.queryStream()).readAll()
  assert.deepEqual(empty.schema, ids)
  assert.equal(empty.numRows, 0)
  await c.execute('INSERT INTO orders VALUES (NULL), (9007199254740992)')
  const rows = await (await report.queryStream()).readAll()
  assert.deepEqual(rows.toArray(), [{ id: null }, { id: 9007199254740993n }])
  assert.deepEqual(rows.schema, ids)
  const count = db.report('SELECT count(*) AS id FROM orders', { schema: ids })
  assert.deepEqual((await (await count.queryStream()).readAll()).toArray(), [{ id: 2n }])
  for (const query of ['SELECT id AS other FROM orders', "SELECT 'text' AS id"]) {
    await assert.rejects(db.report(query, { schema: ids }).queryStream(), { code: StatusCode.InvalidData })
  }
})

test('report readers release the cursor, statement and session once on every exit', async () => {
  const events = []
  const rows = tableFromArrays({ id: [1n] }, ids)
  const db = await openDatabase({
    name: 'reports',
    open: () => ({
      connect: () => ({
        statement(query) {
          return {
            query() {
              if (query === 'fail') { throw new Error('error opening cursor') }
              return { schema: ids, batches: rows.batches, close: () => events.push('reader') }
            },
            close: () => events.push('statement'),
          }
        },
        close: () => events.push('connection'),
      }),
    }),
  })
  assert.throws(() => db.report('  '), { code: StatusCode.InvalidArgument })
  const report = db.report('query', { schema: ids })
  assert.deepEqual(await report.schema(), ids)
  await assert.rejects(report.queryStream({ signal: AbortSignal.abort() }), { code: StatusCode.Cancelled })
  assert.deepEqual(events, [])
  await assert.rejects(db.report('fail').queryStream(), /error opening cursor/)
  assert.deepEqual(events.splice(0), ['statement', 'connection'])
  await assert.rejects(db.report('query').schema(), { code: StatusCode.NotImplemented })
  assert.deepEqual(events.splice(0), ['statement', 'connection'])
  await assert.rejects(db.report('query', { schema: schema([]) }).queryStream(), { code: StatusCode.InvalidData })
  assert.deepEqual(events.splice(0), ['reader', 'statement', 'connection'])
  for (const end of ['break', 'abort', 'close', 'complete', 'database']) {
    const controller = new AbortController()
    const reader = await report.queryStream({ signal: controller.signal })
    if (end === 'abort') { controller.abort() }
    if (end === 'break') {
      for await (const batch of reader) {
        assert.equal(batch.numRows, 1)
        break
      }
    }
    if (end === 'complete') { await reader.readAll() }
    if (end === 'database') { await db.close() }
    await Promise.all([reader.close(), reader.close()])
    assert.deepEqual(events.splice(0), ['reader', 'statement', 'connection'], end)
  }
  await assert.rejects(report.schema(), { code: StatusCode.InvalidState })
  await assert.rejects(report.queryStream(), { code: StatusCode.InvalidState })
  assert.throws(() => db.report('query'), { code: StatusCode.InvalidState })
})
