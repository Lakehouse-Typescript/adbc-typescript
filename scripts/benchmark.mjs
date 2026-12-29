import assert from 'node:assert/strict'
import { performance } from 'node:perf_hooks'
import { DatabaseSync } from 'node:sqlite'
import { openDatabase, IngestMode } from 'adbc-typescript'
import { sqlite } from 'adbc-typescript/sqlite'
import { tableFromArrays } from 'arrow-typescript'
const rounds = 7
for (const n of [128, 4096, 65536]) {
  const rows = tableFromArrays({
    id: Array.from({ length: n }, (_, i) => 9007199254740993n + BigInt(i)),
    note: Array.from({ length: n }, (_, i) => (i % 4 ? 'BOM' : null)),
  })
  const db = await openDatabase(sqlite({ batchSize: 256 })),
    c = await db.connect()
  const raw = new DatabaseSync(':memory:')
  const timing = { ingest: [], prepared: [], sync: [], gather: [] }
  try {
    await c.execute('CREATE TABLE inbox(id INTEGER, note TEXT)')
    const insert = await c.prepare('INSERT INTO inbox VALUES (?,?)')
    insert.bind(rows)
    raw.exec('CREATE TABLE inbox(id INTEGER, note TEXT)')
    const plain = raw.prepare('INSERT INTO inbox VALUES (?, ?)')
    async function run(mode, work) {
      await c.execute('DELETE FROM inbox')
      raw.exec('DELETE FROM inbox')
      const start = performance.now()
      const result = await work()
      timing[mode].push(performance.now() - start)
      assert.equal(result, BigInt(n))
      if (mode !== 'sync') {
        const t = await c.query('SELECT count(*) AS n,min(id) AS lo,max(id) AS hi FROM inbox')
        assert.deepEqual(t.toArray(), [
          { n: BigInt(n), lo: 9007199254740993n, hi: 9007199254740992n + BigInt(n) },
        ])
      }
    }
    for (let i = 0; i < rounds + 2; i++) {
      await run('ingest', () => c.ingest('inbox', rows, { mode: IngestMode.Append }))
      await run('prepared', () => insert.execute())
      const start = performance.now()
      const output = await c.query('SELECT * FROM inbox')
      timing.gather.push(performance.now() - start)
      assert.equal(output.numRows, n)
      await run('sync', () => {
        raw.exec('SAVEPOINT t')
        for (const batch of rows.batches) {
          const a = batch.columns[0],
            b = batch.columns[1]
          for (let i = 0; i < batch.numRows; i++) plain.run(a.get(i), b.get(i))
        }
        raw.exec('RELEASE t')
        return BigInt(n)
      })
    }
    console.log(
      n,
      Object.fromEntries(
        Object.entries(timing).map(([k, v]) => [
          k,
          Number(
            v
              .slice(2)
              .toSorted((a, b) => a - b)[3]
              .toFixed(3),
          ),
        ]),
      ),
    )
  } finally {
    await db.close()
    raw.close()
  }
}
