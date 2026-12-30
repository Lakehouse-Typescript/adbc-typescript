import test from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import {
  Table,
  decimal,
  field,
  schema,
  tableFromArrays,
  tableFromIPC,
  tableToIPC,
  timestamp,
} from 'arrow-typescript'
import { openDatabase, InfoCode, IngestMode, ObjectDepth, StatusCode } from 'adbc-typescript'
import { sqlite } from 'adbc-typescript/sqlite'

const source = tableFromArrays(
  {
    id: [-(1n << 63n), 9007199254740993n, (1n << 63n) - 1n],
    note: ['a\0b', '', null],
    bytes: [Uint8Array.of(255, 0), new Uint8Array(), null],
    seen: [-1n, 0n, 1770000000000001n],
    cents: [-123n, 10n, 999999999999999999999n],
    hot: [false, true, null],
    revision: [1, 2, 2147483647],
  },
  schema([
    field('id', 'int64', false),
    field('note', 'utf8'),
    field('bytes', 'binary'),
    field('seen', timestamp('us', 'UTC')),
    field('cents', decimal(25, 2)),
    field('hot', 'bool'),
    field('revision', 'int32'),
  ]),
)
async function setup(t, options = {}) {
  const db = await openDatabase(sqlite({ batchSize: 2, ...options }))
  t.after(() => db.close())
  return db.connect()
}

test('mixed types survive quoted names, multiple chunks, empty results and IPC', async (t) => {
  const c = await setup(t)
  assert.equal(await c.ingest('ice"box', source), 3n)
  const sql = 'SELECT * FROM "ice""box" ORDER BY id'
  const reader = await c.queryStream(sql)
  const rows = await reader.readAll()
  assert.equal(reader.closed, true)
  assert.deepEqual(
    rows.batches.map((b) => b.numRows),
    [2, 1],
  )
  assert.deepEqual(tableFromIPC(tableToIPC(rows)).toArray(), source.toArray())
  assert.deepEqual(
    (await c.query(sql + ' LIMIT 0')).schema.fields.map((f) => f.type),
    source.schema.fields.map((f) => f.type),
  )
  assert.deepEqual((await c.getTableSchema('ice"box')).fields, source.schema.fields)
  await assert.rejects(c.ingest('ice"box', source), { code: StatusCode.AlreadyExists })
  assert.equal(await c.ingest('ice"box', source, { mode: IngestMode.CreateAppend }), 3n)
  assert.equal((await c.query(sql)).numRows, 6)
  await c.ingest('ice"box', source, { mode: IngestMode.Replace })
  assert.equal((await c.query(sql)).numRows, 3)
  await assert.rejects(c.query('SELECT 1 AS same, 2 AS same'), { code: StatusCode.InvalidArgument })
})

test('prepared bindings preserve nulls, row ordering and exact identities', async (t) => {
  const c = await setup(t)
  await c.execute('CREATE TABLE ids(id INTEGER PRIMARY KEY, label TEXT)')
  const insert = await c.prepare('INSERT INTO ids VALUES (?, ?)')
  const bindings = tableFromArrays({ id: [1n, 9007199254740993n], label: ['sensor', null] })
  assert.equal(await insert.bind(bindings).execute(), 2n)
  await assert.rejects(insert.execute(), { code: StatusCode.Integrity })
  const select = await c.prepare('SELECT label FROM ids WHERE id=?')
  const params = tableFromArrays({ id: [9007199254740993n, 1n, 1n] })
  const data = await select.query({ parameters: params })
  assert.deepEqual(data.toArray(), [{ label: null }, { label: 'sensor' }, { label: 'sensor' }])
  await select.close()
  await assert.rejects(select.query(), { code: StatusCode.InvalidState })
  assert.equal(await c.execute('DELETE FROM ids WHERE id<0'), 0n)
})

test('failed data streams roll back DDL and previously inserted batches', async (t) => {
  const c = await setup(t)
  await c.ingest('readings', source)
  const bad = tableFromArrays({ id: [1n] })
  await assert.rejects(
    c.ingest(
      'readings',
      { schema: source.schema, batches: [source.batches[0], bad] },
      { mode: IngestMode.Replace },
    ),
    { code: StatusCode.InvalidData },
  )
  assert.deepEqual((await c.query('select * from readings order by id')).toArray(), source.toArray())
  const controller = new AbortController()
  async function* failing() {
    yield source.batches[0]
    controller.abort()
    yield source.batches[0]
  }
  await assert.rejects(
    c.ingest('partial', { schema: source.schema, batches: failing() }, { signal: controller.signal }),
    { code: StatusCode.Cancelled },
  )
  await assert.rejects(c.getTableSchema('partial'), { code: StatusCode.NotFound })
  assert.equal(await c.ingest('empty', new Table(source.schema, [])), 0n)
  assert.equal((await c.query('SELECT * FROM empty')).numRows, 0)
})

test('transactions commit, roll back and release outstanding changes on close', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'db-session-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  const db = await openDatabase(sqlite({ filename: join(dir, 'orders.sqlite') }))
  t.after(() => db.close())
  const c = await db.connect()
  await assert.rejects(c.commit(), { code: StatusCode.InvalidState })
  await c.execute('CREATE TABLE readings(id INTEGER)')
  await c.setAutoCommit(false)
  await c.execute('INSERT INTO readings VALUES(1)')
  await c.commit()
  await c.execute('INSERT INTO readings VALUES(2)')
  await c.rollback()
  await c.execute('INSERT INTO readings VALUES(3)')
  await c.close()
  const other = await db.connect()
  assert.deepEqual((await other.query('select id from readings')).toArray(), [{ id: 1n }])
  await db.close()
  assert.equal(other.closed, true)
  await assert.rejects(db.connect(), { code: StatusCode.InvalidState })
})

test('metadata follows catalog, table and column filters and preserves nesting', async (t) => {
  const c = await setup(t)
  await c.execute('CREATE TABLE parcels(tenant TEXT, id INTEGER, weight REAL, PRIMARY KEY (tenant,id))')
  await c.execute('CREATE VIEW visible AS SELECT * FROM parcels')
  const info = await c.getInfo([InfoCode.VendorName, InfoCode.DriverAdbcVersion, 9999])
  assert.deepEqual(info.toArray(), [
    { info_name: 0, info_value: 'SQLite' },
    { info_name: 103, info_value: 1001000n },
  ])
  const result = await c.getObjects({ tableName: 'par%', columnName: 'i_', tableType: ['table'] })
  const [row] = tableFromIPC(tableToIPC(result)).toArray()
  const tables = row.catalog_db_schemas[0].db_schema_tables
  assert.equal(tables.length, 1)
  assert.equal(tables[0].table_columns[0].ordinal_position, 2)
  assert.deepEqual(tables[0].table_constraints[0].constraint_column_names, ['tenant', 'id'])
  assert.equal((await c.getObjects({ depth: ObjectDepth.Catalogs })).toArray()[0].catalog_db_schemas, null)
  assert.equal((await c.getObjects({ catalog: 'missing' })).numRows, 0)
  assert.equal((await c.getTableTypes()).numRows, 2)
})

test('early exit unlocks the connection and inconsistent dynamic values fail explicitly', async (t) => {
  const c = await setup(t, { batchSize: 1 })
  const reader = await c.queryStream("SELECT 1 AS n UNION ALL SELECT 'x'")
  await assert.rejects(c.query('SELECT 1'), { code: StatusCode.InvalidState })
  assert.equal((await reader.next()).value.numRows, 1)
  await assert.rejects(reader.next(), { code: StatusCode.InvalidData })
  const next = await c.queryStream('SELECT 1 AS n UNION ALL SELECT 2')
  for await (const batch of next) {
    assert.equal(batch.numRows, 1)
    break
  }
  assert.equal(next.closed, true)
  assert.equal((await c.query('SELECT 1')).numRows, 1)
})

test('manual mode recovers after SQLite rolls back a transaction on a constraint error', async (t) => {
  const c = await setup(t)
  await c.execute('CREATE TABLE prices(id INTEGER PRIMARY KEY)')
  await c.execute('INSERT INTO prices VALUES(1)')
  assert.equal(await c.execute('CREATE TABLE scratch(id INTEGER)'), -1n)
  const cached = await c.prepare('INSERT INTO prices VALUES(3)')
  await c.setAutoCommit(false)
  await c.execute('INSERT INTO prices VALUES(2)')
  await assert.rejects(c.execute('INSERT OR ROLLBACK INTO prices VALUES(1)'), { code: StatusCode.Integrity })
  await cached.execute()
  await c.rollback()
  await c.ingest('prices', tableFromArrays({ id: [4n] }), { mode: IngestMode.Append })
  await c.rollback()
  await c.setAutoCommit(true)
  assert.deepEqual((await c.query('SELECT * FROM prices')).toArray(), [{ id: 1n }])
  await assert.rejects(c.execute('/* tags */ -- end\n; begin transaction'), {
    code: StatusCode.InvalidArgument,
  })
})

test('binding checks account for comments, strings, numbered parameters and extra statements', async (t) => {
  const c = await setup(t)
  const stmt = await c.prepare("select ?2 AS b, ?1 AS a, '?' AS literal /* ? */ -- ?")
  assert.equal((await stmt.parameterSchema()).fields.length, 2)
  await assert.rejects(stmt.query(), { code: StatusCode.InvalidArgument })
  const rows = await stmt.query({ parameters: tableFromArrays({ a: [10n], b: [20n] }) })
  assert.deepEqual(rows.toArray(), [{ a: 10n, b: 20n, literal: '?' }])
  await assert.rejects(c.execute('create table x(id int); insert into x values(5)'), {
    code: StatusCode.InvalidArgument,
  })
  await assert.rejects(c.getTableSchema('x'), { code: StatusCode.NotFound })
})

test('initial nulls and negative decimal scales survive bounded stream inference', async (t) => {
  const c = await setup(t, { batchSize: 1 })
  const result = await c.query('SELECT NULL AS x UNION ALL SELECT 9223372036854775807')
  assert.deepEqual(result.toArray(), [{ x: null }, { x: 9223372036854775807n }])
  assert.equal(result.batches.length, 2)
  const numbers = tableFromArrays({ n: [123n] }, schema([field('n', decimal(8, -2))]))
  await c.ingest('rounded', numbers)
  const saved = await c.query('SELECT * FROM rounded')
  assert.deepEqual(saved.schema, numbers.schema)
  assert.deepEqual(saved.toArray(), numbers.toArray())
  await assert.rejects(c.ingest('rounded', tableFromArrays({ n: [1n] }), { mode: IngestMode.Append }), {
    code: StatusCode.InvalidArgument,
  })
})

test('transfer forwards batches and closes the upstream reader when the destination rejects the operation', async (t) => {
  const { transfer } = await import('adbc-typescript')
  const a = await setup(t, { batchSize: 1 }),
    b = await setup(t)
  await a.ingest('measurements', source)
  const query = 'SELECT * FROM measurements ORDER BY id'
  assert.deepEqual(await transfer(a, query, b, 'mirror'), { rowsAffected: 3n, rowsRead: 3n, batchCount: 3 })
  await assert.rejects(transfer(a, query, b, 'mirror'), { code: StatusCode.AlreadyExists })
  assert.deepEqual(
    (await a.query(query)).toArray(),
    (await b.query('select * from mirror order by id')).toArray(),
  )
  await assert.rejects(transfer(a, query, a, 'dup'), { code: StatusCode.InvalidArgument })
})

test('metadata filters reject truncation and distinguish empty from omitted codes', async (t) => {
  const c = await setup(t)
  for (const value of [0.5, -1, NaN, Infinity, 2 ** 32]) {
    await assert.rejects(c.getInfo([value]), { code: StatusCode.InvalidArgument })
    await assert.rejects(c.getObjects({ depth: value }), { code: StatusCode.InvalidArgument })
  }
  await assert.rejects(c.getObjects({ depth: 4 }), { code: StatusCode.InvalidArgument })
  const info = await c.getInfo()
  assert.ok(info.numRows > 0)
  const empty = await c.getInfo([])
  assert.equal(empty.numRows, 0)
  assert.deepEqual(empty.schema, info.schema)
})

test('resuming an interrupted copy counts only rows accepted by SQLite', async (t) => {
  const { transfer } = await import('adbc-typescript')
  const input = await setup(t, { batchSize: 2 })
  const moves = tableFromArrays({
    id: [-(1n << 63n), 9007199254740992n, 9007199254740993n, (1n << 63n) - 1n],
    note: [null, '', '東京', 'Mühle'],
  })
  const dir = await mkdtemp(join(tmpdir(), 'db-resume-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  const db = await openDatabase(sqlite({ filename: join(dir, 'moves.sqlite') }))
  t.after(() => db.close())
  const first = await db.connect()
  await first.execute('CREATE TABLE moves(id INTEGER PRIMARY KEY ON CONFLICT IGNORE, note TEXT)')
  await input.ingest('moves', moves)
  await first.ingest('moves', moves.slice(0, 1), { mode: IngestMode.Append })
  await first.close()

  const target = await db.connect()
  const query = 'SELECT * FROM moves ORDER BY id'
  const replay = () => transfer(input, query, target, 'moves', { mode: IngestMode.CreateAppend })
  await target.setAutoCommit(false)
  assert.deepEqual(await replay(), { rowsRead: 4n, rowsAffected: 3n, batchCount: 2 })
  await target.rollback()
  assert.deepEqual((await target.query(query)).toArray(), moves.slice(0, 1).toArray())
  assert.equal(await target.ingest('moves', moves, { mode: IngestMode.Append }), 3n)
  await target.commit()
  assert.deepEqual(await replay(), { rowsRead: 4n, rowsAffected: 0n, batchCount: 2 })
  assert.deepEqual((await target.query(query)).toArray(), moves.toArray())
})

test('dynamic columns keep their positions through inference and streaming', async (t) => {
  const c = await setup(t, { batchSize: 1, inferenceRows: 3 })
  const data = await c.query(`SELECT NULL AS "note", 1 AS "7", NULL AS "0"
    UNION ALL SELECT '清', 2, NULL
    UNION ALL SELECT '', 3, 9007199254740993
    UNION ALL SELECT NULL, 4, -9223372036854775808`)
  assert.deepEqual(data.schema.fields.map((f) => f.name), ['note', '7', '0'])
  assert.deepEqual(data.toArray(), [
    { note: null, 7: 1n, 0: null },
    { note: '清', 7: 2n, 0: null },
    { note: '', 7: 3n, 0: 9007199254740993n },
    { note: null, 7: 4n, 0: -(1n << 63n) },
  ])
})

test('prepared reads follow reordered and added columns on the first query after replacement', async (t) => {
  const c = await setup(t, { batchSize: 1 })
  await c.ingest('moves', tableFromArrays({ origin: ['west'], destination: ['east'] }))
  const sql = 'SELECT * FROM moves'
  const read = await c.prepare(sql)
  const describe = await c.prepare(sql)
  const replacement = tableFromArrays({
    destination: ['東京', ''],
    origin: ['Berlin', null],
    id: [9007199254740992n, 9007199254740993n],
  })
  await c.ingest('moves', replacement, { mode: IngestMode.Replace })
  const result = await read.query()
  assert.deepEqual(result.schema, replacement.schema)
  assert.deepEqual(result.toArray(), replacement.toArray())
  assert.deepEqual(await describe.schema(), replacement.schema)
  await c.ingest('moves', replacement.select(['id', 'origin']).slice(0, 0), { mode: IngestMode.Replace })
  assert.deepEqual((await read.query()).schema, replacement.select(['id', 'origin']).schema)
})

test('a column reorder between parameter batches stops a copy before mixing rows', async (t) => {
  const { transfer } = await import('adbc-typescript')
  const dir = await mkdtemp(join(tmpdir(), 'db-rebind-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  const db = await openDatabase(sqlite({ filename: join(dir, 'stations.db'), batchSize: 1 }))
  t.after(() => db.close())
  const input = await db.connect()
  const writer = await db.connect()
  const output = await setup(t)
  await writer.ingest('moves', tableFromArrays({ origin: ['west'], destination: ['east'] }))
  const ids = tableFromArrays({ id: [9007199254740992n, 9007199254740993n] })
  async function* pages() {
    yield ids.slice(0, 1).batches[0]
    await writer.ingest('moves', tableFromArrays({ destination: ['north'], origin: ['south'] }), {
      mode: IngestMode.Replace,
    })
    yield ids.slice(1).batches[0]
  }
  const query = 'SELECT *, ? AS id FROM moves'
  await assert.rejects(
    transfer(input, query, output, 'copy', { parameters: { schema: ids.schema, batches: pages() } }),
    { code: StatusCode.InvalidData },
  )
  await assert.rejects(output.getTableSchema('copy'), { code: StatusCode.NotFound })
  assert.deepEqual((await input.query('SELECT * FROM moves')).toArray(), [
    { destination: 'north', origin: 'south' },
  ])
})

test('an empty parameter result still validates the current layout before a transfer commits', async (t) => {
  const { transfer } = await import('adbc-typescript')
  const dir = await mkdtemp(join(tmpdir(), 'db-layout-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  const db = await openDatabase(sqlite({ filename: join(dir, 'catalog.db'), batchSize: 1 }))
  t.after(() => db.close())
  const input = await db.connect()
  const writer = await db.connect()
  const target = await setup(t)
  await writer.ingest('moves', tableFromArrays({ origin: ['west'] }))
  const ids = tableFromArrays({ flag: [1n, 0n] })
  const empty = await input.prepare('SELECT * FROM moves WHERE ?')
  const describe = await input.prepare('SELECT * FROM moves')
  const replacement = tableFromArrays({ destination: ['east'], origin: ['west'] })
  async function* pages() {
    yield ids.slice(0, 1).batches[0]
    await writer.ingest('moves', replacement, { mode: IngestMode.Replace })
    yield ids.slice(1).batches[0]
  }
  const parameters = { schema: ids.schema, batches: pages() }
  await assert.rejects(transfer(input, 'SELECT * FROM moves WHERE ?', target, 'copy', { parameters }), {
    code: StatusCode.InvalidData,
  })
  await assert.rejects(target.getTableSchema('copy'), { code: StatusCode.NotFound })
  assert.deepEqual((await empty.query({ parameters: ids.slice(0, 0) })).schema, replacement.schema)
  assert.deepEqual(await describe.schema(), replacement.schema)
})
