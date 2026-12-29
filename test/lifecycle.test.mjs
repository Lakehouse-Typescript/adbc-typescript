import assert from 'node:assert/strict'
import { test } from 'node:test'
import { tableFromArrays } from 'arrow-typescript'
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
