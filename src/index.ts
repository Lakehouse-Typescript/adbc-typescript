import { asError, invalid, state } from './errors.js'
import { createReport, type QueryReport, type ReportOptions } from './report.js'
import type { AdbcDriver, DriverDatabase, IngestOptions, Query } from './driver.js'
import { type QueryOptions, releaseAll, Connection } from './connection.js'
export { type QueryOptions, Connection, Statement } from './connection.js'

export * from './driver.js'
export { AdbcError, StatusCode, type ErrorDetails } from './errors.js'
export { BatchReader } from './batches.js'
export type { QueryReport, ReportOptions } from './report.js'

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
