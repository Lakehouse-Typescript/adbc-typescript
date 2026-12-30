import assert from 'node:assert/strict'
import { test } from 'node:test'
import { cp, mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { RecordBatch, tableFromArrays, tableFromIPC, tableToIPC } from 'arrow-typescript'
import { sqlite } from 'adbc-typescript/sqlite'
import { openDatabase, StatusCode } from 'adbc-typescript'

function capture(produce) {
  const closed = []
  const driver = {
    name: 'lifecycle',
    open: () => ({
      close() {
        closed.push('database')
      },
      connect: () => ({
        statement() {
          return {
            query: produce,
            close() {
              closed.push('statement')
            },
          }
        },
        close() {
          closed.push('connection')
        },
      }),
    }),
  }
  return { driver, closed }
}
const table = tableFromArrays({ n: [1n, 2n] })

test('closing an unread result releases each handle in order, exactly once', async () => {
  const { driver, closed } = capture(() => ({
    schema: table.schema,
    batches: table.batches,
    close() {
      closed.push('cursor')
    },
  }))
  const db = await openDatabase(driver)
  const c = await db.connect()
  const reader = await c.queryStream('select')
  await Promise.all([db.close(), db.close()])
  await reader.close()
  assert.deepEqual(closed, ['cursor', 'statement', 'connection', 'database'])
  await assert.rejects(c.query('q'), { code: StatusCode.InvalidState })
})

test('a malformed driver batch fails once and releases its connection lease', async (t) => {
  let bad = true
  const { driver } = capture(() =>
    bad ? { schema: table.schema, batches: tableFromArrays({ wrong: ['s'] }).batches } : table,
  )
  const db = await openDatabase(driver)
  t.after(() => db.close())
  const c = await db.connect()
  await assert.rejects(c.query('q'), { code: StatusCode.InvalidData })
  bad = false
  const stream = await c.queryStream('q')
  assert.deepEqual((await stream.readAll()).toArray(), table.toArray())
  assert.equal((await stream.next()).done, true)
  await assert.rejects(c.getTableTypes(), { code: StatusCode.NotImplemented })
})

test('concurrent reads are rejected while cancellation interrupts a pending driver', async (t) => {
  const { driver } = capture(({ signal }) => ({
    schema: table.schema,
    batches: (async function* () {
      await new Promise((_, reject) =>
        signal.addEventListener('abort', () => reject(signal.reason), { once: true }),
      )
    })(),
  }))
  const db = await openDatabase(driver)
  t.after(() => db.close())
  const conn = await db.connect()
  const controller = new AbortController()
  const stream = await conn.queryStream('slow', { signal: controller.signal })
  const first = stream.next()
  await assert.rejects(stream.next(), { code: StatusCode.InvalidState })
  controller.abort()
  await assert.rejects(first, { code: StatusCode.Cancelled })
  assert.ok(stream.closed)
  await assert.rejects(
    conn.query('deadline', { signal: AbortSignal.abort(new DOMException('expired', 'TimeoutError')) }),
    { code: StatusCode.Timeout },
  )
})

test('a late connection is released if the database closes while opening', async () => {
  let closed = 0
  const { promise, resolve } = Promise.withResolvers()
  const db = await openDatabase({ name: 'late', open: () => ({ connect: () => promise }) })
  const pending = db.connect()
  const closing = db.close()
  resolve({
    close() {
      closed++
    },
  })
  await assert.rejects(pending, { code: StatusCode.InvalidState })
  await closing
  assert.equal(closed, 1)
})

test('independent Arrow installs can bind batches, tables and asynchronous driver results', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'adbc-arrow-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  await cp(new URL('../', import.meta.resolve('arrow-typescript')), dir, { recursive: true })
  const other = await import(pathToFileURL(join(dir, 'dist/index.js')))
  const ids = other.tableFromArrays({ n: [0n, 9007199254740993n, -1n] }).batches[0].slice(1)
  assert.ok(!(ids instanceof RecordBatch))

  const db = await openDatabase(sqlite())
  t.after(() => db.close())
  const conn = await db.connect()
  assert.equal(await conn.ingest('items', new other.Table(ids.schema, [ids])), 2n)
  const filtered = await conn.query('select n from items where n = ?', { parameters: ids.slice(0, 1) })
  assert.deepEqual(filtered.toArray(), [{ n: 9007199254740993n }])

  const tags = other.list(other.struct([other.field('label', 'utf8', false)]))
  const schema = other.schema([other.field('tags', tags), other.field('kind', 'utf8')], { origin: 'test' })
  const batch = new other.RecordBatch(schema, [
    other.vectorFromArray([[], [{ label: '東京' }, null], null], tags),
    other.dictionaryFromArray(['old', 'new', null]),
  ], 3, { page: '1' }).slice(1)
  const { driver } = capture(({ parameters }) => parameters ?? ({
    schema: structuredClone(schema),
    batches: (async function* () {
      yield batch.slice(0, 0)
      yield batch
    })(),
  }))
  const remote = await openDatabase(driver)
  t.after(() => remote.close())
  const client = await remote.connect()
  const empty = await client.query('echo', { parameters: ids.slice(0, 0) })
  assert.deepEqual(empty.batches.map((b) => b.numRows), [0])
  const local = await client.query('echo', { parameters: table.batches[0] })
  assert.equal(local.batches[0], table.batches[0])
  const result = await client.query('q')
  assert.deepEqual(result.batches.map((b) => b.numRows), [0, 2])
  assert.ok(result.batches[1] instanceof RecordBatch)
  assert.equal(result.batches[1].columns[0], batch.columns[0])
  const restored = tableFromIPC(tableToIPC(result))
  assert.deepEqual(restored.toArray(), batch.toArray())
  assert.deepEqual(restored.schema, schema)
  assert.deepEqual(restored.batches[1].metadata, batch.metadata)

  batch.columns[0].children[0] = other.vectorFromArray([1n])
  await assert.rejects(client.query('q'), { code: StatusCode.InvalidData })

  const required = other.schema([other.field('n', 'int64', false)])
  const bad = new other.RecordBatch(required, ids.columns)
  bad.columns[0] = other.vectorFromArray([1n, null], 'int64')
  const broken = ids.slice()
  broken.columns[0] = { ...ids.columns[0] }
  for (const value of [bad, broken, { ...ids }, null]) {
    await assert.rejects(conn.ingest('bad', { schema: value?.schema ?? ids.schema, batches: [value] }), {
      code: StatusCode.InvalidData,
    })
  }
})
