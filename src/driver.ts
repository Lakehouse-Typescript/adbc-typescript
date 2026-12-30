import type { RecordBatch, Schema, Table } from 'arrow-typescript'

export type Awaitable<T> = T | Promise<T>
export type Batches = Iterable<RecordBatch> | AsyncIterable<RecordBatch>

/** Supplying the schema separately also describes streams with zero batches. */
export interface BatchSource {
  readonly schema: Schema
  readonly batches: Batches
}

export type BindInput = RecordBatch | BatchSource | (AsyncIterable<RecordBatch> & { readonly schema: Schema })

export interface DriverResult extends BatchSource {
  /** ADBC uses -1 for an unknown count. */
  readonly rowsAffected?: bigint
  /** Release resources allocated before iteration, even if the reader is never pulled. */
  close?(): Awaitable<void>
}

export interface SubstraitPlan {
  readonly plan: Uint8Array
  readonly version: string
}

export type Query = string | SubstraitPlan

export interface CallOptions {
  signal?: AbortSignal
}

export interface Execution {
  /** The report's declared output, available for drivers resolving untyped expressions. */
  readonly resultSchema?: Schema
  readonly signal: AbortSignal
  readonly parameters?: BatchSource
}

export interface PartitionedResult {
  readonly schema: Schema
  readonly partitions: readonly Uint8Array[]
  readonly rowsAffected: bigint
}

export const IngestMode = {
  Create: 'adbc.ingest.mode.create',
  Append: 'adbc.ingest.mode.append',
  Replace: 'adbc.ingest.mode.replace',
  CreateAppend: 'adbc.ingest.mode.create_append',
} as const
export type IngestMode = (typeof IngestMode)[keyof typeof IngestMode]

export interface TableRef {
  tableName: string
  catalog?: string
  dbSchema?: string
}

export interface IngestOptions extends CallOptions {
  mode?: IngestMode
  catalog?: string
  dbSchema?: string
  temporary?: boolean
}

export interface IngestRequest extends TableRef {
  mode: IngestMode
  temporary: boolean
  signal: AbortSignal
}

export enum InfoCode {
  VendorName = 0,
  VendorVersion = 1,
  VendorArrowVersion = 2,
  VendorSql = 3,
  VendorSubstrait = 4,
  VendorSubstraitMinVersion = 5,
  VendorSubstraitMaxVersion = 6,
  DriverName = 100,
  DriverVersion = 101,
  DriverArrowVersion = 102,
  DriverAdbcVersion = 103,
}

export enum ObjectDepth {
  All = 0,
  Catalogs = 1,
  Schemas = 2,
  Tables = 3,
}

export interface GetObjectsOptions extends CallOptions {
  depth?: ObjectDepth
  catalog?: string
  dbSchema?: string
  tableName?: string
  tableType?: readonly string[]
  columnName?: string
}

export interface StatisticsOptions extends CallOptions {
  catalog?: string
  dbSchema?: string
  tableName?: string
  approximate?: boolean
}

export interface DriverStatement {
  query(execution: Execution): Awaitable<DriverResult>
  execute?(execution: Execution): Awaitable<bigint>
  prepare?(signal: AbortSignal): Awaitable<void>
  parameterSchema?(signal: AbortSignal): Awaitable<Schema>
  schema?(execution: Execution): Awaitable<Schema>
  partitions?(execution: Execution): Awaitable<PartitionedResult>
  close?(): Awaitable<void>
}

export interface DriverConnection {
  statement(query: Query): DriverStatement
  ingest?(request: IngestRequest, data: BatchSource): Awaitable<bigint>
  readPartition?(partition: Uint8Array, signal: AbortSignal): Awaitable<DriverResult>
  setAutoCommit?(enabled: boolean): Awaitable<void>
  commit?(): Awaitable<void>
  rollback?(): Awaitable<void>
  getTableSchema?(table: TableRef, signal: AbortSignal): Awaitable<Schema>
  getTableTypes?(signal: AbortSignal): Awaitable<Table>
  getObjects?(options: GetObjectsOptions, signal: AbortSignal): Awaitable<Table>
  getInfo?(codes: readonly number[] | undefined, signal: AbortSignal): Awaitable<Table>
  getStatisticNames?(signal: AbortSignal): Awaitable<Table>
  getStatistics?(options: StatisticsOptions, signal: AbortSignal): Awaitable<Table>
  /** Release the session and roll back outstanding work. */
  close?(): Awaitable<void>
}

export interface DriverDatabase {
  connect(): Awaitable<DriverConnection>
  close?(): Awaitable<void>
}

export interface AdbcDriver {
  readonly name: string
  open(): Awaitable<DriverDatabase>
}
