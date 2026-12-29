import {
  AdbcDatabase,
  AdbcError as DriverError,
  type ConnectOptions,
  type InfoCode,
  type AdbcConnection,
} from '@apache-arrow/adbc-driver-manager'
import * as arrow from 'apache-arrow'
import { Table, tableFromIPC, tableToIPC, type RecordBatch } from 'arrow-typescript'
import type { AdbcDriver, DriverConnection, BatchSource, DriverResult } from './driver.js'
import { AdbcError, StatusCode, checkAbort, unsupported } from './errors.js'

export type { ConnectOptions } from '@apache-arrow/adbc-driver-manager'

const codes = new Map(
  Object.entries(StatusCode)
    .filter(([, value]) => typeof value === 'number')
    .map(([name, value]) => [name.toUpperCase(), value as StatusCode]),
)

// The native manager spells ADBC_STATUS_INVALID_ARGUMENT in the plural.
codes.set('INVALIDARGUMENTS', StatusCode.InvalidArgument)

async function call<T>(work: () => T | Promise<T>): Promise<T> {
  try {
    return await work()
  } catch (cause) {
    if (!(cause instanceof DriverError)) throw cause
    const code = codes.get(
      cause.code
        .replace(/^ADBC_STATUS_/, '')
        .replaceAll('_', '')
        .toUpperCase(),
    )
    throw new AdbcError(code ?? StatusCode.Unknown, cause.message, {
      cause,
      ...(cause.vendorCode === undefined ? {} : { vendorCode: cause.vendorCode }),
      ...(cause.sqlState === undefined ? {} : { sqlState: cause.sqlState }),
    })
  }
}

function count(n: number): bigint {
  if (!Number.isSafeInteger(n)) throw new AdbcError(StatusCode.InvalidData, 'Inexact native row count')
  return BigInt(n)
}

function toLocal(table: arrow.Table) {
  return tableFromIPC(arrow.tableToIPC(table, 'stream'))
}

// Validate the complete binding before submitting a possibly mutating native operation.
async function toNative(data: BatchSource): Promise<arrow.Table> {
  const batches: RecordBatch[] = []
  for await (const batch of data.batches) batches.push(batch)
  return arrow.tableFromIPC(tableToIPC(new Table(data.schema, batches), 'stream'))
}

async function result(reader: arrow.RecordBatchReader, signal: AbortSignal): Promise<DriverResult> {
  try {
    await reader.open()
    const schema = toLocal(new arrow.Table(reader.schema)).schema
    async function* read() {
      for await (const batch of reader) {
        checkAbort(signal)
        yield* toLocal(new arrow.Table(batch)).batches
      }
    }
    return {
      schema,
      batches: read(),
      close: async () => {
        await reader.cancel()
      },
    }
  } catch (cause) {
    await reader.cancel()
    throw cause
  }
}

function session(c: AdbcConnection): DriverConnection {
  return {
    statement(query) {
      if (typeof query !== 'string') unsupported('native Substrait execution')
      return {
        query: ({ parameters, signal }) =>
          call(async () => {
            const input = parameters && (await toNative(parameters))
            checkAbort(signal)
            return result(await c.queryStream(query, input), signal)
          }),
        execute: ({ parameters, signal }) =>
          call(async () => {
            const input = parameters && (await toNative(parameters))
            checkAbort(signal)
            return count(await c.execute(query, input))
          }),
      }
    },
    ingest({ tableName, signal, ...options }, data) {
      return call(async () => {
        const input = await toNative(data)
        checkAbort(signal)
        return count(await c.ingest(tableName, input, options))
      })
    },
    getTableSchema: (options) =>
      call(async () => toLocal(new arrow.Table(await c.getTableSchema(options))).schema),
    getTableTypes: () => call(async () => toLocal(await c.getTableTypes())),
    getObjects: ({ tableType, signal: _signal, ...rest }) =>
      call(async () =>
        toLocal(await c.getObjects({ ...rest, ...(tableType && { tableType: [...tableType] }) })),
      ),
    getInfo: (codes) => call(async () => toLocal(await c.getInfo(codes && ([...codes] as InfoCode[])))),
    setAutoCommit: (enabled) => call(() => c.setAutoCommit(enabled)),
    commit: () => call(() => c.commit()),
    rollback: () => call(() => c.rollback()),
    close: () => call(() => c.close()),
  }
}

/** Load an installed ADBC driver by path, URI or configuration profile. */
export function native(options: ConnectOptions): AdbcDriver {
  return {
    name: 'ADBC driver manager',
    open: () =>
      call(() => {
        const db = new AdbcDatabase(options)
        return {
          connect: () => call(async () => session(await db.connect())),
          close: () => call(() => db.close()),
        }
      }),
  }
}

export function duckdb(driver: string, path?: string): AdbcDriver {
  return native({
    driver,
    entrypoint: 'duckdb_adbc_init',
    ...(path === undefined ? {} : { databaseOptions: { path } }),
  })
}
export function postgresql(uri: string, driver = 'postgresql'): AdbcDriver {
  return native({ driver, databaseOptions: { uri } })
}
