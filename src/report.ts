import type { Schema } from 'arrow-typescript'
import type { BatchReader, CallOptions, Database, Query } from './index.js'
import { checkAbort, invalid, state } from './errors.js'

export interface ReportOptions {
  /** Fixed result schema for expressions or drivers with limited metadata. */
  readonly schema?: Schema
}

/** A repeatable query with an independent connection for each operation. */
export interface QueryReport {
  schema(options?: CallOptions): Promise<Schema>
  queryStream(options?: CallOptions): Promise<BatchReader>
}

export function validateQuery(query: Query) {
  if (typeof query === 'string' ? !query.trim() : !(query?.plan instanceof Uint8Array) || !query.version) {
    invalid('Supply SQL or a versioned Substrait plan')
  }
}

export function createReport(database: Database, query: Query, { schema }: ReportOptions): QueryReport {
  validateQuery(query)
  const statement = typeof query === 'string' ? query : { version: query.version, plan: new Uint8Array(query.plan) }
  function guard({ signal }: CallOptions) {
    if (database.closed) { state('Database is closed') }
    if (signal) { checkAbort(signal) }
  }
  return {
    async schema(options = {}) {
      guard(options)
      if (schema) { return schema }
      const connection = await database.connect()
      try {
        return await connection.statement(statement).schema(options)
      } finally {
        await connection.close()
      }
    },
    async queryStream(options = {}) {
      guard(options)
      const connection = await database.connect()
      try {
        return await connection.statement(statement).stream(options, 'connection', schema)
      } catch (error) {
        await connection.close().catch(() => {})
        throw error
      }
    },
  }
}
