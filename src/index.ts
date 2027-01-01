import { schemaEquals, type Schema, type Table } from 'arrow-typescript'
import { BatchReader, source } from './batches.js'
import { AdbcError, StatusCode, asError, checkAbort, invalid, state, unsupported } from './errors.js'
import { createReport, validateQuery, type QueryReport, type ReportOptions } from './report.js'
import {
  IngestMode,
  type AdbcDriver,
  type Awaitable,
  type BindInput,
  type CallOptions,
  type DriverConnection,
  type DriverDatabase,
  type DriverStatement,
  type Execution,
  type GetObjectsOptions,
  type IngestOptions,
  type PartitionedResult,
  type Query,
  type StatisticsOptions,
  type TableRef,
  type DriverResult,
} from './driver.js'

export * from './driver.js'
export { AdbcError, StatusCode, type ErrorDetails } from './errors.js'
export { BatchReader } from './batches.js'
export type { QueryReport, ReportOptions } from './report.js'

export interface QueryOptions extends CallOptions {
  parameters?: BindInput
}

async function releaseAll(resources: Iterable<{ close(): Promise<void> }>, finish: () => Awaitable<void>) {
  const results = await Promise.allSettled(Array.from(resources, (r) => r.close()))
  await finish()
  for (const result of results) if (result.status === 'rejected') throw result.reason
}

function combine(a: AbortSignal, b?: AbortSignal): AbortSignal {
  return b ? AbortSignal.any([a, b]) : a
}

export async function openDatabase(driver: AdbcDriver): Promise<Database> {
  try {
    return new Database(await driver.open())
  } catch (cause) {
    throw asError(cause)
  }
}

export class Database implements AsyncDisposable {
  readonly #connections = new Set<Connection>()
  readonly #opening = new Set<Promise<Connection>>()
  #closing?: Promise<void>
  /** @internal */
  constructor(private readonly backend: DriverDatabase) {}
  get closed() {
    return !!this.#closing
  }

  /** Describe and stream a reusable query on separate, automatically closed sessions. */
  report(query: Query, options: ReportOptions = {}): QueryReport {
    if (this.closed) { state('Database is closed') }
    return createReport(this, query, options)
  }

  async connect(): Promise<Connection> {
    if (this.closed) state('Database is closed')
    const opening = Promise.resolve().then(async () => {
      const driver = await this.backend.connect()
      if (this.closed) {
        await driver.close?.()
        state('Database closed during connect')
      }
      const connection = new Connection(driver, () => this.#connections.delete(connection))
      this.#connections.add(connection)
      return connection
    })
    this.#opening.add(opening)
    try {
      return await opening
    } catch (cause) {
      throw asError(cause)
    } finally {
      this.#opening.delete(opening)
    }
  }

  close(): Promise<void> {
    return (this.#closing ??= Promise.resolve()
      .then(async () => {
        await Promise.allSettled(this.#opening)
        await releaseAll(this.#connections, () => this.backend.close?.())
      })
      .catch((cause) => {
        throw asError(cause)
      }))
  }
  [Symbol.asyncDispose]() {
    return this.close()
  }
}

export class Connection implements AsyncDisposable {
  readonly #statements = new Set<Statement>()
  readonly #lifetime = new AbortController()
  #pending?: Promise<void> | undefined
  #closing?: Promise<void>
  #autoCommit = true
  /** @internal */
  constructor(
    private readonly backend: DriverConnection,
    private readonly detach: () => void,
  ) {}
  get closed() {
    return !!this.#closing
  }
  get autoCommit() {
    return this.#autoCommit
  }

  #guard() {
    if (this.closed) state('Connection is closed')
    if (this.#pending) state('Finish the active operation or close its reader first')
  }

  // Keep the connection leased until the driver releases its cursor, including early exits.
  /** @internal */
  async run<T>(
    options: CallOptions,
    work: (signal: AbortSignal, release: () => void) => Awaitable<T>,
  ): Promise<T> {
    this.#guard()
    const signal = combine(this.#lifetime.signal, options.signal)
    checkAbort(signal)
    let resolve!: () => void
    this.#pending = new Promise<void>((done) => {
      resolve = done
    })
    let released = false
    const release = () => {
      if (released) return
      released = true
      this.#pending = undefined
      resolve()
    }
    try {
      const result = await work(signal, release)
      if (!(result instanceof BatchReader)) release()
      else if (signal.aborted) await result.close()
      checkAbort(signal)
      return result
    } catch (cause) {
      release()
      throw asError(cause, signal)
    }
  }

  statement(query: Query): Statement {
    this.#guard()
    validateQuery(query)
    try {
      const stmt = new Statement(this, this.backend.statement(query), () => this.#statements.delete(stmt))
      this.#statements.add(stmt)
      return stmt
    } catch (cause) {
      throw asError(cause)
    }
  }

  async prepare(query: Query, options: CallOptions = {}): Promise<Statement> {
    const stmt = this.statement(query)
    try {
      await stmt.prepare(options)
      return stmt
    } catch (cause) {
      await stmt.close().catch(() => {})
      throw cause
    }
  }

  async queryStream(query: Query, options: QueryOptions = {}): Promise<BatchReader> {
    const stmt = this.statement(query)
    try {
      return await stmt.stream(options, 'statement')
    } catch (cause) {
      await stmt.close().catch(() => {})
      throw cause
    }
  }
  async query(query: Query, options: QueryOptions = {}): Promise<Table> {
    return (await this.queryStream(query, options)).readAll()
  }
  async execute(query: Query, options: QueryOptions = {}): Promise<bigint> {
    const stmt = this.statement(query)
    try {
      return await stmt.execute(options)
    } finally {
      await stmt.close()
    }
  }
  ingest(tableName: string, input: BindInput, options: IngestOptions = {}): Promise<bigint> {
    return this.run(options, (signal) => {
      if (!tableName || !tableName.trim()) invalid('Expected a table name')
      if (!this.backend.ingest) unsupported('bulk ingestion')
      const { mode = IngestMode.Create, temporary = false, catalog, dbSchema } = options
      if (!Object.values(IngestMode).includes(mode)) invalid('Unknown ingestion mode')
      return this.backend.ingest(
        {
          tableName,
          mode,
          temporary,
          signal,
          ...(catalog === undefined ? {} : { catalog }),
          ...(dbSchema === undefined ? {} : { dbSchema }),
        },
        source(input, signal),
      )
    })
  }
  readPartition(partition: Uint8Array, options: CallOptions = {}): Promise<BatchReader> {
    return this.run(options, async (signal, release) => {
      if (!this.backend.readPartition) unsupported('partition reads')
      return makeReader(await this.backend.readPartition(partition, signal), signal, release)
    })
  }
  setAutoCommit(enabled: boolean): Promise<void> {
    return this.run({}, async () => {
      if (typeof enabled !== 'boolean') invalid('Expected a boolean autocommit setting')
      if (enabled === this.#autoCommit) return
      if (!this.backend.setAutoCommit) unsupported('transactions')
      await this.backend.setAutoCommit(enabled)
      this.#autoCommit = enabled
    })
  }
  #finishTransaction(action: 'commit' | 'rollback') {
    return this.run({}, () => {
      if (this.#autoCommit) state('Disable autocommit before ' + action)
      if (!this.backend[action]) unsupported(action)
      return this.backend[action]()
    })
  }
  commit() {
    return this.#finishTransaction('commit')
  }
  rollback() {
    return this.#finishTransaction('rollback')
  }

  getTableSchema(table: TableRef | string, options: CallOptions = {}): Promise<Schema> {
    return this.run(
      options,
      (signal) =>
        this.backend.getTableSchema?.(typeof table === 'string' ? { tableName: table } : table, signal) ??
        unsupported('table schemas'),
    )
  }
  getTableTypes(options: CallOptions = {}): Promise<Table> {
    return this.run(options, (signal) => this.backend.getTableTypes?.(signal) ?? unsupported('table types'))
  }
  getInfo(codes?: readonly number[], options: CallOptions = {}): Promise<Table> {
    return this.run(options, async (signal) => {
      const requested = codes && [...codes]
      if (requested?.some((n) => !Number.isInteger(n) || n < 0 || n > 0xffffffff))
        invalid('Expected unsigned 32-bit information codes')
      const info = await (this.backend.getInfo?.(requested, signal) ?? unsupported('driver info'))
      // Some native drivers interpret an empty array as an omitted filter.
      return requested?.length === 0 && info.numRows ? info.slice(0, 0) : info
    })
  }
  getObjects(options: GetObjectsOptions = {}): Promise<Table> {
    return this.run(options, (signal) => {
      const { depth } = options
      if (depth !== undefined && (!Number.isInteger(depth) || depth < 0 || depth > 3))
        invalid('Expected an object depth from 0 through 3')
      return this.backend.getObjects?.(options, signal) ?? unsupported('object discovery')
    })
  }
  getStatistics(options: StatisticsOptions = {}): Promise<Table> {
    return this.run(
      options,
      (signal) => this.backend.getStatistics?.(options, signal) ?? unsupported('statistics'),
    )
  }
  getStatisticNames(options: CallOptions = {}): Promise<Table> {
    return this.run(
      options,
      (signal) => this.backend.getStatisticNames?.(signal) ?? unsupported('statistic names'),
    )
  }
  close(): Promise<void> {
    return (this.#closing ??= Promise.resolve()
      .then(async () => {
        if (this.#pending) { this.#lifetime.abort() }
        await this.#pending
        await releaseAll(this.#statements, () => this.backend.close?.())
      })
      .finally(this.detach)
      .catch((cause) => {
        throw asError(cause)
      }))
  }
  [Symbol.asyncDispose]() {
    return this.close()
  }
}

async function makeReader(
  result: DriverResult, signal: AbortSignal, release: () => Awaitable<void>, expected?: Schema,
) {
  try {
    checkAbort(signal)
    if (expected && !schemaEquals(result.schema, expected)) {
      throw new AdbcError(StatusCode.InvalidData, 'Report result differs from the declared schema')
    }
    return new BatchReader(result, signal, release)
  } catch (error) {
    await result.close?.()
    throw error
  }
}

export class Statement implements AsyncDisposable {
  readonly #lifetime = new AbortController()
  #closing?: Promise<void>
  #bound: BindInput | undefined
  #pending: Promise<void> | undefined
  /** @internal */
  constructor(
    private readonly connection: Connection,
    private readonly backend: DriverStatement,
    private readonly detach: () => void,
  ) {}
  get closed() {
    return !!this.#closing
  }
  #guard() {
    if (this.closed || this.connection.closed) state('Statement is closed')
    if (this.#pending) state('Statement has an active operation or reader')
  }
  bind(parameters: BindInput): this {
    this.#guard()
    this.#bound = parameters
    return this
  }
  async #run<T>(
    options: QueryOptions,
    fn: (execution: Execution, release: () => void) => Awaitable<T>,
  ): Promise<T> {
    this.#guard()
    const params = options.parameters ?? this.#bound
    const signal = combine(this.#lifetime.signal, options.signal)
    let resolve!: () => void
    this.#pending = new Promise((done) => {
      resolve = done
    })
    let finished = false
    const finish = () => {
      if (finished) return
      finished = true
      this.#pending = undefined
      resolve()
    }
    try {
      const result = await this.connection.run({ signal }, (signal, release) =>
        fn({ signal, ...(params === undefined ? {} : { parameters: source(params, signal) }) }, () => {
          finish()
          release()
        }),
      )
      if (!(result instanceof BatchReader)) finish()
      return result
    } catch (cause) {
      finish()
      throw cause
    }
  }
  prepare(options: CallOptions = {}) {
    return this.#run(options, ({ signal }) => {
      if (!this.backend.prepare) unsupported('prepared statements')
      return this.backend.prepare(signal)
    })
  }
  parameterSchema(options: CallOptions = {}): Promise<Schema> {
    return this.#run(
      options,
      ({ signal }) => this.backend.parameterSchema?.(signal) ?? unsupported('parameter schemas'),
    )
  }
  schema(options: QueryOptions = {}): Promise<Schema> {
    return this.#run(options, (execution) => this.backend.schema?.(execution) ?? unsupported('query schemas'))
  }
  partitions(options: QueryOptions = {}): Promise<PartitionedResult> {
    return this.#run(
      options,
      (execution) => this.backend.partitions?.(execution) ?? unsupported('partitioned queries'),
    )
  }
  execute(options: QueryOptions = {}): Promise<bigint> {
    return this.#run(
      options,
      (execution) => this.backend.execute?.(execution) ?? unsupported('statement updates'),
    )
  }
  /** @internal */
  stream(
    options: QueryOptions, scope: 'manual' | 'statement' | 'connection', resultSchema?: Schema,
  ): Promise<BatchReader> {
    return this.#run(options, async (execution, release) => {
      const result = await this.backend.query(resultSchema ? { ...execution, resultSchema } : execution)
      return makeReader(
        result,
        execution.signal,
        async () => {
          release()
          if (scope === 'connection') { await this.connection.close() }
          else if (scope === 'statement') { await this.close() }
        },
        resultSchema,
      )
    })
  }
  queryStream(options: QueryOptions = {}) {
    return this.stream(options, 'manual')
  }
  async query(options: QueryOptions = {}) {
    return (await this.queryStream(options)).readAll()
  }
  close(): Promise<void> {
    return (this.#closing ??= Promise.resolve()
      .then(async () => {
        if (this.#pending) this.#lifetime.abort()
        await this.#pending
        await this.backend.close?.()
      })
      .finally(this.detach)
      .catch((cause) => {
        throw asError(cause)
      }))
  }
  [Symbol.asyncDispose]() {
    return this.close()
  }
}

export type TransferOptions = QueryOptions & IngestOptions

export interface TransferResult {
  rowsRead: bigint
  /** The destination driver reports -1n when the affected count is unknown. */
  rowsAffected: bigint
  batchCount: number
}

/** Forward one cursor between sessions with pull-based backpressure. */
export async function transfer(
  from: Connection,
  query: Query,
  to: Connection,
  tableName: string,
  options: TransferOptions = {},
): Promise<TransferResult> {
  if (from === to) invalid('Transfer requires two independent sessions')
  const { parameters, ...ingest } = options
  const reader = await from.queryStream(query, {
    ...(parameters && { parameters }),
    ...(options.signal && { signal: options.signal }),
  })
  let rowsRead = 0n,
    batchCount = 0
  async function* batches() {
    for await (const batch of reader) {
      rowsRead += BigInt(batch.numRows)
      batchCount++
      yield batch
    }
  }
  try {
    const rowsAffected = await to.ingest(tableName, { schema: reader.schema, batches: batches() }, ingest)
    return { rowsRead, rowsAffected, batchCount }
  } finally {
    await reader.close()
  }
}
