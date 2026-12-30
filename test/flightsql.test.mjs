import assert from 'node:assert/strict'
import test from 'node:test'
import { createServer } from 'node:http'
import { once } from 'node:events'
import { tableFromArrays, tableToIPC } from 'arrow-typescript'
import {
  CancelFlightInfoRequest,
  CancelFlightInfoResult,
  CancelStatus,
  FlightServer,
  FlightSqlService,
  FlightSqlProtocol as protocol,
  FlightInfo,
  FlightEndpoint,
  SchemaResult,
  Result,
  ticket,
  flightSchemaToIpc,
  encodeFlightBatches,
  decodeFlightBatches,
  flightSqlActionResult,
  flightSqlPreparedStatementBindResult,
  flightSqlUpdateResult,
} from 'arrow-flight'
import { openDatabase, IngestMode, StatusCode } from 'adbc-typescript'
import { flightSql } from 'adbc-typescript/flightsql'

test(
  'Flight SQL transfers two endpoints, parameters, transactions and ingestion on loopback',
  { timeout: 15000 },
  async () => {
    const parts = [tableFromArrays({ id: [-1n, 0n] }), tableFromArrays({ id: [9007199254740993n] })]
    const inputs = [],
      actions = [],
      commands = []
    const schema = flightSchemaToIpc(parts[0].schema)
    const info = FlightInfo.create({
      schema,
      ordered: true,
      totalRecords: 3n,
      totalBytes: -1n,
      endpoint: parts.map((_, i) => FlightEndpoint.create({ ticket: ticket(String(i)) })),
    })
    const server = new FlightServer(
      new FlightSqlService({
        getFlightInfo(_ctx, command) {
          commands.push(command)
          return info
        },
        getSchema() {
          return SchemaResult.create({ schema })
        },
        doGet(_ctx, request) {
          return encodeFlightBatches(parts[Number(Buffer.from(request.ticket).toString())].batches)
        },
        async *doPut(_ctx, command, messages) {
          commands.push(command)
          const data = []
          if (command.type === 'CommandStatementIngest' || command.type === 'CommandPreparedStatementQuery') {
            for await (const batch of decodeFlightBatches(messages)) data.push(...batch.toArray())
            inputs.push(data)
          }
          if (command.type === 'CommandPreparedStatementQuery')
            yield flightSqlPreparedStatementBindResult(Buffer.from('bound'))
          else yield flightSqlUpdateResult(BigInt(data.length || 1))
        },
        doAction(_ctx, action) {
          actions.push(action)
          if (action.type === 'CreatePreparedStatement')
            return [
              flightSqlActionResult(
                'ActionCreatePreparedStatementResult',
                protocol.ActionCreatePreparedStatementResult,
                {
                  preparedStatementHandle: Buffer.from('id'),
                  parameterSchema: schema,
                  datasetSchema: schema,
                },
              ),
            ]
          if (action.type === 'BeginTransaction')
            return [
              flightSqlActionResult('ActionBeginTransactionResult', protocol.ActionBeginTransactionResult, {
                transactionId: Buffer.from('transaction'),
              }),
            ]
          return [Result.create({})]
        },
      }),
    )
    const port = await server.start('127.0.0.1:0')
    const db = await openDatabase(flightSql('127.0.0.1:' + port))
    try {
      const c = await db.connect()
      const rows = parts.flatMap((t) => t.toArray())
      assert.deepEqual((await c.query('select id from t')).toArray(), rows)
      const stmt = c.statement('select id from t')
      assert.deepEqual(await stmt.schema(), parts[0].schema)
      const tickets = await stmt.partitions()
      assert.equal(tickets.partitions.length, 2)
      for (const [i, token] of tickets.partitions.entries())
        assert.deepEqual((await (await c.readPartition(token)).readAll()).toArray(), parts[i].toArray())
      await assert.rejects(c.readPartition(new Uint8Array()), { code: StatusCode.InvalidArgument })
      await stmt.close()
      const prepared = await c.prepare('select id from t where id = ?')
      assert.deepEqual(await prepared.parameterSchema(), parts[0].schema)
      assert.deepEqual((await prepared.bind(parts[1]).query()).toArray(), rows)
      await prepared.close()
      assert.deepEqual(inputs.shift(), parts[1].toArray())
      assert.equal(Buffer.from(actions.at(-1).request.preparedStatementHandle).toString(), 'bound')
      await c.setAutoCommit(false)
      assert.equal(await c.ingest('readings', parts[0], { mode: IngestMode.CreateAppend }), 2n)
      assert.deepEqual(inputs.shift(), parts[0].toArray())
      const ingest = commands.at(-1).request
      assert.equal(ingest.table, 'readings')
      assert.equal(ingest.tableDefinitionOptions.ifNotExist, 1)
      assert.equal(ingest.tableDefinitionOptions.ifExists, 2)
      assert.equal(Buffer.from(ingest.transactionId).toString(), 'transaction')
      await c.commit()
      assert.equal(await c.execute('delete from t'), 1n)
      await c.rollback()
      assert.deepEqual(
        actions.slice(-4).map((a) => a.type),
        ['BeginTransaction', 'EndTransaction', 'BeginTransaction', 'EndTransaction'],
      )
    } finally {
      await db.close()
      await server.close()
    }
  },
)

async function loopback(t, handlers) {
  const server = new FlightServer(new FlightSqlService(handlers))
  const port = await server.start('127.0.0.1:0')
  const db = await openDatabase(flightSql('127.0.0.1:' + port))
  t.after(async () => {
    try {
      await db.close()
    } finally {
      await server.close()
    }
  })
  return db.connect()
}

test(
  'prepared SQL and Substrait handles follow commit, rollback and autocommit changes',
  { timeout: 15000 },
  async (t) => {
    const data = tableFromArrays({ id: [-9223372036854775808n, 9007199254740993n, 9223372036854775807n] })
    const schema = flightSchemaToIpc(data.schema)
    const info = FlightInfo.create({ schema, endpoint: [FlightEndpoint.create({ ticket: ticket('rows') })] })
    const text = (bytes) => (bytes ? Buffer.from(bytes).toString() : '')
    const live = new Map(),
      created = [],
      uses = [],
      ends = [],
      bindings = []
    let tx = '',
      count = 0
    function record({ type, request }) {
      const handle = text(request.preparedStatementHandle)
      uses.push([type, live.get(handle), tx])
      return handle
    }
    const c = await loopback(t, {
      getFlightInfo(_ctx, cmd) {
        record(cmd)
        return info
      },
      getSchema(_ctx, cmd) {
        record(cmd)
        return SchemaResult.create({ schema })
      },
      doGet() {
        return encodeFlightBatches(data.batches)
      },
      async *doPut(_ctx, cmd, messages) {
        const handle = record(cmd)
        if (cmd.type === 'CommandPreparedStatementQuery') {
          for await (const batch of decodeFlightBatches(messages)) bindings.push(batch.toArray())
          const replacement = handle + '-bound'
          live.set(replacement, live.get(handle))
          live.delete(handle)
          yield flightSqlPreparedStatementBindResult(Buffer.from(replacement))
        } else yield flightSqlUpdateResult(3n)
      },
      doAction(_ctx, action) {
        const { type, request } = action
        if (type === 'BeginTransaction') {
          tx = 'tx' + ++count
          return [
            flightSqlActionResult('ActionBeginTransactionResult', protocol.ActionBeginTransactionResult, {
              transactionId: Buffer.from(tx),
            }),
          ]
        }
        if (type === 'CreatePreparedStatement' || type === 'CreatePreparedSubstraitPlan') {
          const handle = 'stmt' + created.length
          const owner = text(request.transactionId)
          created.push([type, owner])
          live.set(handle, owner)
          return [
            flightSqlActionResult(
              'ActionCreatePreparedStatementResult',
              protocol.ActionCreatePreparedStatementResult,
              {
                preparedStatementHandle: Buffer.from(handle),
                datasetSchema: schema,
                parameterSchema: schema,
              },
            ),
          ]
        }
        if (type === 'ClosePreparedStatement') live.delete(record(action))
        if (type === 'EndTransaction') {
          ends.push([text(request.transactionId), request.action, live.size])
          tx = ''
        }
        return [Result.create({})]
      },
    })
    const stmt = await c.prepare('select id from t where id = ?')
    stmt.bind(data)
    assert.deepEqual((await stmt.query()).toArray(), data.toArray())
    await c.setAutoCommit(false)
    assert.deepEqual((await stmt.query()).toArray(), data.toArray())
    const plan = await c.prepare({ plan: Uint8Array.of(1, 2), version: '0.60.0' })
    await c.commit()
    assert.deepEqual(await stmt.schema(), data.schema)
    assert.deepEqual(await stmt.parameterSchema(), data.schema)
    await plan.prepare()
    assert.equal(await plan.execute(), 3n)
    await c.rollback()
    const { partitions } = await stmt.partitions()
    assert.deepEqual((await (await c.readPartition(partitions[0])).readAll()).toArray(), data.toArray())
    await c.setAutoCommit(true)
    assert.deepEqual((await stmt.query()).toArray(), data.toArray())
    await stmt.close()
    await c.setAutoCommit(false)
    assert.deepEqual(await plan.parameterSchema(), data.schema)
    await c.close()
    assert.equal(plan.closed, true)
    assert.deepEqual(
      uses.filter(([, owner, current]) => owner !== current),
      [],
    )
    const sql = 'CreatePreparedStatement',
      substrait = 'CreatePreparedSubstraitPlan'
    assert.deepEqual(created, [
      [sql, ''],
      [sql, 'tx1'],
      [substrait, 'tx1'],
      [sql, 'tx2'],
      [substrait, 'tx2'],
      [sql, 'tx3'],
      [sql, ''],
      [substrait, 'tx4'],
    ])
    assert.deepEqual(ends, [
      ['tx1', 1, 0],
      ['tx2', 2, 0],
      ['tx3', 1, 0],
      ['tx4', 2, 0],
    ])
    assert.equal(live.size, 0)
    assert.equal(uses.filter(([type]) => type === 'ClosePreparedStatement').length, created.length)
    assert.deepEqual(
      bindings,
      Array.from({ length: 5 }, () => data.toArray()),
    )
  },
)

test(
  'partitions support HTTP downloads and connection reuse, with early errors for invalid IPC and missing tickets',
  { timeout: 15000 },
  async (t) => {
    const data = tableFromArrays({ id: [9007199254740993n] })
    const schema = flightSchemaToIpc(data.schema)
    const http = createServer((_request, response) => {
      response.writeHead(200, { 'content-type': 'application/vnd.apache.arrow.stream' })
      response.end(tableToIPC(data))
    })
    http.listen(0, '127.0.0.1')
    await once(http, 'listening')
    t.after(() => http[Symbol.asyncDispose]())
    const remote = FlightEndpoint.create({
      location: [{ uri: 'http://127.0.0.1:' + http.address().port + '/stream' }],
    })
    const local = FlightEndpoint.create({
      ticket: ticket('here'),
      location: [{ uri: 'arrow-flight-reuse-connection://?' }],
    })
    const missing = FlightEndpoint.create({})
    const malformed = FlightEndpoint.create({ ticket: ticket('bad'), location: [{ uri: 'grpc://' }] })
    const c = await loopback(t, {
      getFlightInfo(_ctx, { request }) {
        if (request.query === 'invalid schema')
          return FlightInfo.create({ schema: Uint8Array.of(1), endpoint: [local] })
        return FlightInfo.create({ endpoint: request.query === 'broken' ? [missing] : [remote, local] })
      },
      getSchema() {
        return SchemaResult.create({ schema })
      },
      doGet() {
        return encodeFlightBatches(data.batches)
      },
    })
    const token = (endpoint, s = schema) => FlightInfo.encode(FlightInfo.create({ schema: s, endpoint }))
    for (const bytes of [
      Uint8Array.of(255),
      token([missing]),
      token([malformed]),
      token([remote, local]),
      token([local], Uint8Array.of(1)),
    ])
      await assert.rejects(c.readPartition(bytes), { code: StatusCode.InvalidArgument })
    await assert.rejects(c.query('invalid schema'), { code: StatusCode.InvalidData })
    const bad = c.statement('broken')
    await assert.rejects(bad.partitions(), { code: StatusCode.InvalidData })
    await assert.rejects(bad.query(), { code: StatusCode.InvalidData })
    const stmt = c.statement('select id from t')
    const { partitions } = await stmt.partitions()
    assert.equal(partitions.length, 2)
    for (const partition of partitions)
      assert.deepEqual((await (await c.readPartition(partition)).readAll()).toArray(), data.toArray())
    const reader = await stmt.queryStream()
    await reader.close()
    assert.deepEqual((await stmt.query()).toArray(), [...data.toArray(), ...data.toArray()])
  },
)

test(
  'failed commit leaves the transaction available for rollback without reusing stale parameters',
  { timeout: 15000 },
  async (t) => {
    const data = tableFromArrays({ id: [123n] })
    const schema = flightSchemaToIpc(data.schema)
    const transactions = [],
      reads = [],
      closed = [],
      ended = []
    const read = (bytes) => Buffer.from(bytes).toString()
    const c = await loopback(t, {
      getFlightInfo(_ctx, { request }) {
        reads.push(read(request.preparedStatementHandle))
        return FlightInfo.create({ schema, endpoint: [] })
      },
      async *doPut(_ctx, _cmd, messages) {
        for await (const batch of decodeFlightBatches(messages))
          assert.deepEqual(batch.toArray(), data.toArray())
        yield flightSqlPreparedStatementBindResult(Buffer.from('parameters'))
      },
      doAction(_ctx, { type, request }) {
        if (type === 'BeginTransaction')
          return [
            flightSqlActionResult('ActionBeginTransactionResult', protocol.ActionBeginTransactionResult, {
              transactionId: Buffer.from('tx'),
            }),
          ]
        if (type === 'CreatePreparedStatement') {
          transactions.push(read(request.transactionId))
          return [
            flightSqlActionResult(
              'ActionCreatePreparedStatementResult',
              protocol.ActionCreatePreparedStatementResult,
              { preparedStatementHandle: Buffer.from('stmt' + transactions.length), parameterSchema: schema },
            ),
          ]
        }
        if (type === 'ClosePreparedStatement') closed.push(read(request.preparedStatementHandle))
        if (type === 'EndTransaction') {
          ended.push([read(request.transactionId), request.action])
          if (request.action === 1) throw new Error('commit declined')
        }
        return [Result.create({})]
      },
    })
    await c.setAutoCommit(false)
    const stmt = await c.prepare('select ?')
    await stmt.query({ parameters: data })
    await stmt.query()
    await assert.rejects(c.commit(), /commit declined/)
    await stmt.query()
    await c.rollback()
    await stmt.close()
    assert.deepEqual(reads, ['parameters', 'stmt2', 'stmt3'])
    assert.deepEqual(closed, reads)
    assert.deepEqual(transactions, ['tx', 'tx', 'tx'])
    assert.deepEqual(ended, [
      ['tx', 1],
      ['tx', 2],
    ])
  },
)

test('unread Flight results release owned tickets and leave borrowed partitions readable', async (t) => {
  const table = tableFromArrays({ id: [9007199254740993n] })
  const schema = flightSchemaToIpc(table.schema)
  const cancelled = []
  let issued = 0
  let reads = 0
  const server = new FlightServer(
    new FlightSqlService({
      getFlightInfo(_context, command) {
        return FlightInfo.create({
          schema: command.request.query === 'invalid' ? Uint8Array.of(1) : schema,
          endpoint: [FlightEndpoint.create({ ticket: ticket(String(++issued)) })],
        })
      },
      doGet() {
        reads++
        return encodeFlightBatches(table.batches)
      },
    }, {
      doAction(_context, action) {
        assert.equal(action.type, 'CancelFlightInfo')
        const { info } = CancelFlightInfoRequest.decode(action.body)
        cancelled.push(Buffer.from(info.endpoint[0].ticket.ticket).toString())
        return [Result.create({ body: CancelFlightInfoResult.encode({ status: CancelStatus.CANCEL_STATUS_CANCELLED }) })]
      },
    }),
  )
  const port = await server.start('127.0.0.1:0')
  const db = await openDatabase(flightSql('127.0.0.1:' + port))
  t.after(async () => { await db.close(); await server.close() })
  const c = await db.connect()
  const first = await c.queryStream('unread')
  await Promise.all([first.close(), first.close()])
  const controller = new AbortController()
  const second = await c.queryStream('aborted', { signal: controller.signal })
  controller.abort()
  await second.close()
  await assert.rejects(c.queryStream('invalid'), { code: StatusCode.InvalidData })
  assert.deepEqual(cancelled, ['1', '2', '3'])
  const stmt = c.statement('partition')
  const { partitions } = await stmt.partitions()
  await (await c.readPartition(partitions[0])).close()
  assert.equal(reads, 0)
  assert.deepEqual((await (await c.readPartition(partitions[0])).readAll()).toArray(), table.toArray())
  assert.equal(reads, 1)
  assert.deepEqual(cancelled, ['1', '2', '3'])
})
