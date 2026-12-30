import {
  FlightClient,
  FlightInfo,
  FlightSqlClient,
  FlightSqlProtocol,
  flightSchemaFromIpc,
  flightSchemaToIpc,
  type FlightClientOptions,
  type FlightEndpoint,
  type FlightSqlPreparedStatement,
} from 'arrow-flight'
import { Table } from 'arrow-typescript'
import {
  IngestMode,
  type AdbcDriver,
  type DriverConnection,
  type DriverResult,
  type DriverStatement,
  type Execution,
  type Query,
} from './driver.js'
import { AdbcError, StatusCode, invalid, unsupported } from './errors.js'

// Flight HTTP locations carry the stream URL directly. Only DoGet needs a ticket.
function readable(endpoint: FlightEndpoint) {
  const ticket = endpoint.ticket !== undefined
  if (!endpoint.location.length) return ticket
  return endpoint.location.some(({ uri }) => {
    if (uri === '' || uri === 'arrow-flight-reuse-connection://?') return ticket
    const url = URL.parse(uri)
    if (!url) return false
    if (/^https?:\/\//i.test(uri)) return true
    if (url.protocol === 'grpc+unix:') return ticket && !!url.pathname
    return ticket && !!url.host && ['grpc:', 'grpc+tcp:', 'grpc+tls:'].includes(url.protocol)
  })
}

async function decodeSchema(bytes: Uint8Array, code = StatusCode.InvalidData) {
  try {
    return await flightSchemaFromIpc(bytes)
  } catch (cause) {
    throw new AdbcError(code, 'Invalid Flight SQL Arrow schema', { cause })
  }
}

type Release = () => Promise<void>

function statement(
  client: FlightSqlClient,
  query: Query,
  begin: (signal: AbortSignal) => Promise<Uint8Array | undefined>,
  handles: Set<Release>,
): DriverStatement {
  // The ADBC statement outlives a transaction. Its Flight handle belongs to just one.
  let wasPrepared = false
  let prepared: FlightSqlPreparedStatement | undefined
  let closing: Promise<void> | undefined
  let bound = false
  function release() {
    if (!prepared) return Promise.resolve()
    return (closing ??= prepared.close().finally(() => {
      prepared = undefined
      closing = undefined
      bound = false
      handles.delete(release)
    }))
  }
  async function prepare(signal: AbortSignal) {
    if (!prepared) {
      const transaction = await begin(signal)
      prepared =
        typeof query === 'string'
          ? await client.createPreparedStatement(query, transaction, { signal })
          : await client.createPreparedSubstraitPlan(query.plan, query.version, transaction, { signal })
      wasPrepared = true
      handles.add(release)
    }
    return prepared
  }
  async function bind({ signal, parameters }: Execution) {
    // A one-call parameter override must not leak into the next execution.
    if (bound && !parameters) await release()
    if (parameters) {
      const stmt = await prepare(signal)
      bound = true
      await stmt.bind(parameters.batches, { signal, schema: parameters.schema })
    } else if (wasPrepared) await prepare(signal)
  }
  async function describe(signal: AbortSignal) {
    if (prepared) return prepared.getSchema({ signal })
    const transaction = await begin(signal)
    return typeof query === 'string'
      ? client.getQuerySchema(query, transaction, { signal })
      : client.getSubstraitSchema(query.plan, query.version, transaction, { signal })
  }
  async function cancel(info: FlightInfo) {
    // Optional on older servers. The original request may already be aborted.
    if (info.endpoint.length) {
      await client.cancelFlightInfo(info, { signal: AbortSignal.timeout(1000) }).catch(() => {})
    }
  }
  async function execute(request: Execution) {
    await bind(request)
    const { signal } = request
    const info = await (prepared
      ? prepared.execute({ signal })
      : typeof query === 'string'
        ? client.execute(query, await begin(signal), { signal })
        : client.executeSubstrait(query.plan, query.version, await begin(signal), { signal }))
    try {
      if (!info.endpoint.every(readable)) {
        throw new AdbcError(StatusCode.InvalidData, 'Flight endpoint needs a ticket or HTTP location')
      }
      const schema = info.schema.length ? await decodeSchema(info.schema) : await describe(signal)
      return { info, schema }
    } catch (error) {
      await cancel(info)
      throw error
    }
  }
  return {
    async prepare(signal) {
      await prepare(signal)
    },
    async parameterSchema(signal) {
      const stmt = await prepare(signal)
      if (!stmt.parameterSchema.length) unsupported('parameter schema for this Flight SQL statement')
      return decodeSchema(stmt.parameterSchema)
    },
    async schema(request) {
      await bind(request)
      return describe(request.signal)
    },
    async query(request) {
      const { info, schema } = await execute(request)
      const options = { signal: request.signal, expectedSchema: schema }
      let started = false
      let finished = false
      async function* batches() {
        started = true
        yield* client.queryBatches(info, options)
        finished = true
      }
      return {
        schema,
        batches: batches(),
        // Returning an unstarted generator skips its body, including any finally block.
        close: () => (!finished && (!started || info.endpoint.length > 1) ? cancel(info) : undefined),
      }
    },
    async partitions(request) {
      const { info, schema } = await execute(request)
      const ipc = info.schema.length ? info.schema : flightSchemaToIpc(schema)
      const partitions = info.endpoint.map((endpoint) =>
        FlightInfo.encode({ ...info, schema: ipc, endpoint: [endpoint] }),
      )
      return { schema, partitions, rowsAffected: -1n }
    },
    async execute(request) {
      await bind(request)
      if (prepared) return prepared.executeUpdate({ signal: request.signal })
      if (typeof query !== 'string') unsupported('unprepared Substrait updates')
      return client.executeUpdate(query, await begin(request.signal), { signal: request.signal })
    },
    close: release,
  }
}

function session(flight: FlightClient): DriverConnection {
  const client = new FlightSqlClient(flight)
  const handles = new Set<Release>()
  let transaction: Uint8Array | undefined
  let manual = false
  async function begin(signal: AbortSignal) {
    if (manual && !transaction) transaction = await client.beginTransaction({ signal })
    return transaction
  }
  async function releaseHandles() {
    const results = await Promise.allSettled(Array.from(handles, (release) => release()))
    for (const result of results) if (result.status === 'rejected') throw result.reason
  }
  async function finish(commit: boolean) {
    if (!transaction) return
    await releaseHandles()
    if (commit) await client.commit(transaction)
    else await client.rollback(transaction)
    transaction = undefined
  }
  return {
    statement: (query) => statement(client, query, begin, handles),
    async readPartition(bytes, signal): Promise<DriverResult> {
      let info: FlightInfo
      try {
        info = FlightInfo.decode(bytes)
      } catch (cause) {
        throw new AdbcError(StatusCode.InvalidArgument, 'Invalid Flight SQL partition', { cause })
      }
      if (!info.schema.length || info.endpoint.length !== 1 || !readable(info.endpoint[0]!))
        invalid('Expected one readable Flight endpoint and schema')
      const schema = await decodeSchema(info.schema, StatusCode.InvalidArgument)
      const options = { signal, expectedSchema: schema }
      return { schema, batches: client.queryBatches(info, options) }
    },
    async ingest(request, data) {
      const { mode, signal, tableName, catalog, dbSchema, temporary } = request
      await begin(signal)
      const command = FlightSqlProtocol.CommandStatementIngest.create({
        table: tableName,
        temporary,
        ...(catalog === undefined ? {} : { catalog }),
        ...(dbSchema === undefined ? {} : { schema: dbSchema }),
        ...(transaction && { transactionId: transaction }),
        tableDefinitionOptions: {
          ifNotExist: mode === IngestMode.Append ? 2 : 1,
          ifExists: mode === IngestMode.Replace ? 3 : mode === IngestMode.Create ? 1 : 2,
        },
      })
      return client.executeIngest(command, data.batches, { signal, schema: data.schema })
    },
    async getTableTypes(signal) {
      const info = await client.getTableTypes({ signal })
      const batches = []
      for await (const batch of client.queryBatches(info, { signal })) batches.push(batch)
      return new Table(await decodeSchema(info.schema), batches)
    },
    async setAutoCommit(enabled) {
      if (enabled) await finish(true)
      else {
        await releaseHandles()
        transaction = await client.beginTransaction()
      }
      manual = !enabled
    },
    commit: () => finish(true),
    rollback: () => finish(false),
    async close() {
      try {
        await finish(false)
      } finally {
        flight.close()
      }
    },
  }
}

export function flightSql(address: string, options: FlightClientOptions = {}): AdbcDriver {
  return { name: 'Flight SQL', open: () => ({ connect: () => session(new FlightClient(address, options)) }) }
}
