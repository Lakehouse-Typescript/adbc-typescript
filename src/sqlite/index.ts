import { DatabaseSync, type StatementSync, type SQLInputValue } from 'node:sqlite'
import {
  recordBatchFromArrays,
  schemaEquals,
  field,
  schema as arrowSchema,
  type Schema,
} from 'arrow-typescript'
import {
  IngestMode,
  type AdbcDriver,
  type BatchSource,
  type DriverConnection,
  type DriverStatement,
  type Execution,
  type IngestRequest,
} from '../driver.js'
import { AdbcError, StatusCode, checkAbort, invalid, unsupported } from '../errors.js'
import { cell, declaration, layout, parameter, quote, type SqlRow } from './columns.js'
import { analyze } from './sql.js'
import { metadata } from './metadata.js'

export interface SqliteOptions {
  filename?: string
  batchSize?: number
  readOnly?: boolean
  /** Look ahead for non-null expression types in the first output batches. */
  inferenceRows?: number
}

function status(error: unknown): never {
  if (!(error instanceof Error) || !('errcode' in error) || typeof error.errcode !== 'number') throw error
  const code = error.errcode & 255
  const status =
    code === 19
      ? StatusCode.Integrity
      : code === 8
        ? StatusCode.Unauthorized
        : code === 9
          ? StatusCode.Cancelled
          : code === 14
            ? StatusCode.Io
            : /already exists/i.test(error.message)
              ? StatusCode.AlreadyExists
              : /no such (table|column)/i.test(error.message)
                ? StatusCode.NotFound
                : StatusCode.InvalidArgument
  throw new AdbcError(status, error.message, { vendorCode: error.errcode, cause: error })
}

async function* boundRows(source: BatchSource | undefined, signal: AbortSignal) {
  if (!source) {
    yield []
    return
  }
  for await (const batch of source.batches) {
    for (let i = 0; i < batch.numRows; i++) {
      checkAbort(signal)
      yield batch.columns.map((vector, j) => parameter(vector.get(i), batch.schema.fields[j]!.type))
    }
  }
}

async function atomic<T>(db: DatabaseSync, work: () => Promise<T>): Promise<T> {
  db.exec('SAVEPOINT adbc_write')
  try {
    const result = await work()
    db.exec('RELEASE adbc_write')
    return result
  } catch (cause) {
    if (db.isTransaction) db.exec('ROLLBACK TO adbc_write; RELEASE adbc_write')
    return status(cause)
  }
}

function batchOf(rows: SqlRow[], schema: Schema) {
  const columns = Object.fromEntries(
    schema.fields.map(({ name, type }, index) => [
      name,
      rows.map((row) => cell(row[index], type, name)),
    ]),
  )
  return recordBatchFromArrays(columns, schema)
}

type SqlColumns = ReturnType<StatementSync['columns']>

function resultColumns(stmt: StatementSync, previous?: SqlColumns) {
  const columns = stmt.columns()
  if (!columns.length) {
    invalid('Use execute for statements without result columns')
  }
  if (previous) {
    const changed =
      columns.length !== previous.length ||
      columns.some((c, i) => c.name !== previous[i]!.name || c.type !== previous[i]!.type)
    if (changed) {
      throw new AdbcError(StatusCode.InvalidData, 'SQLite result columns changed between parameter sets')
    }
    return previous
  }
  if (new Set(columns.map((c) => c.name)).size !== columns.length) {
    invalid('Use distinct aliases for query columns')
  }
  return columns
}

async function queryResult(
  prepare: (refresh?: boolean) => StatementSync,
  { parameters, signal, resultSchema }: Execution,
  size: number,
  lookahead: number,
) {
  const stmt = prepare()
  resultColumns(stmt)
  let observed: SqlColumns | undefined
  async function* chunks() {
    let rows: SqlRow[] = []
    try {
      for await (const bound of boundRows(parameters, signal)) {
        let first = true
        for (const row of stmt.iterate(...bound)) {
          // SQLite can recompile a prepared SELECT on its first step after a table replacement.
          if (first) {
            observed = resultColumns(stmt, observed)
            first = false
          }
          // The Node types still describe objects after setReturnArrays(true).
          rows.push(row as unknown as SqlRow)
          if (rows.length === size) {
            yield rows
            rows = []
            checkAbort(signal)
          }
        }
        if (first) {
          // Stepping to SQLITE_DONE can recompile the statement even when no row matched.
          observed = resultColumns(stmt, observed)
        }
      }
      if (rows.length) {
        yield rows
      }
    } catch (cause) {
      status(cause)
    }
  }
  const iterator = chunks()
  try {
    let next = await iterator.next()
    // Empty parameter streams never step the cached statement.
    const columns = observed ?? resultColumns(prepare(true))
    const buffered: SqlRow[][] = []
    const unknown = new Set<number>()
    for (const [i, field] of layout(columns).fields.entries()) {
      if (field.type === 'null') {
        unknown.add(i)
      }
    }
    let sampled = 0
    while (!next.done) {
      buffered.push(next.value)
      sampled += next.value.length
      for (const i of unknown) {
        if (next.value.some((row) => row[i] != null)) {
          unknown.delete(i)
        }
      }
      if (resultSchema || !unknown.size || sampled >= lookahead) {
        break
      }
      next = await iterator.next()
    }
    const schema = layout(columns, buffered.length > 1 ? buffered.flat() : buffered[0], resultSchema)
    async function* read() {
      for (const rows of buffered) {
        yield batchOf(rows, schema)
      }
      buffered.length = 0
      for await (const rows of iterator) {
        yield batchOf(rows, schema)
      }
    }
    return {
      schema,
      batches: read(),
      close: async () => {
        await iterator.return(undefined)
      },
    }
  } catch (error) {
    await iterator.return(undefined)
    throw error
  }
}

function statement(
  db: DatabaseSync,
  sql: string,
  size: number,
  lookahead: number,
  ensure: () => void,
): DriverStatement {
  const { count, changes } = analyze(sql)
  function validate(input?: BatchSource) {
    if ((input?.schema.fields.length ?? 0) !== count) invalid('Expected ' + count + ' SQLite parameters')
    ensure()
  }
  let cached: StatementSync | undefined
  function prepare(refresh = false) {
    if (cached && !refresh) return cached
    try {
      if (refresh) {
        // Step a read-only schema query so changes from other connections reach SQLite's schema cache.
        db.prepare('PRAGMA table_list').get()
      }
      const stmt = db.prepare(sql)
      if (analyze(sql.slice(stmt.sourceSQL.length)).verb) invalid('Expected exactly one SQL statement')
      stmt.setReadBigInts(true)
      stmt.setReturnArrays(true)
      cached = stmt
      return stmt
    } catch (cause) {
      return status(cause)
    }
  }
  return {
    prepare() {
      prepare()
    },
    parameterSchema() {
      prepare()
      return arrowSchema(Array.from({ length: count }, (_, i) => field(String(i + 1), 'null')))
    },
    schema: () => layout(prepare(true).columns()),
    async query(execution) {
      validate(execution.parameters)
      return queryResult(prepare, execution, size, lookahead)
    },
    async execute({ parameters, signal }) {
      validate(parameters)
      const stmt = prepare()
      if (stmt.columns().length) invalid('Use query for statements with result columns')
      const run = (values: SQLInputValue[]) => {
        try {
          const written = stmt.run(...values).changes
          return changes ? BigInt(written) : -1n
        } catch (cause) {
          return status(cause)
        }
      }
      if (!parameters) return run([])
      return atomic(db, async () => {
        let count = 0n
        const values: SQLInputValue[] = []
        // Iterate synchronously inside each Arrow batch to avoid one promise per row.
        for await (const batch of parameters.batches) {
          for (let i = 0; i < batch.numRows; i++) {
            for (let j = 0; j < batch.numCols; j++)
              values[j] = parameter(batch.columns[j]!.get(i), batch.schema.fields[j]!.type)
            count += run(values)
          }
          checkAbort(signal)
        }
        return changes ? count : -1n
      })
    },
  }
}

function ingest(db: DatabaseSync, request: IngestRequest, data: BatchSource) {
  return atomic(db, async () => {
    const { tableName, mode, temporary, signal } = request
    if (request.dbSchema || (request.catalog && request.catalog !== (temporary ? 'temp' : 'main')))
      unsupported('this SQLite catalog or schema')
    const name = (temporary ? 'temp.' : 'main.') + quote(tableName)
    const fields = data.schema.fields
    if (!fields.length) invalid('Ingestion requires at least one field')
    if (mode === IngestMode.Replace) db.exec('DROP TABLE IF EXISTS ' + name)
    if (mode !== IngestMode.Append) {
      const specs = fields.map(
        (f) => quote(f.name) + ' ' + declaration(f.type) + (f.nullable ? '' : ' NOT NULL'),
      )
      db.exec(
        'CREATE TABLE ' +
          (mode === IngestMode.CreateAppend ? 'IF NOT EXISTS ' : '') +
          name +
          ' (' +
          specs.join(',') +
          ')',
      )
    }
    if (mode === IngestMode.Append || mode === IngestMode.CreateAppend) {
      const columns = db
        .prepare('SELECT ' + fields.map((f) => quote(f.name)).join(',') + ' FROM ' + name + ' LIMIT 0')
        .columns()
      const target = layout(columns)
      for (const [j, f] of fields.entries()) {
        const actual = target.fields[j]!.type
        const widening = actual === 'int64' && typeof f.type === 'string' && /^u?int(8|16|32)$/.test(f.type)
        if (
          !widening &&
          !schemaEquals(f.type, actual) &&
          !(actual === 'float64' && f.type === 'float32') &&
          !(actual === 'binary' && f.type === 'largeBinary') &&
          !(actual === 'utf8' && f.type === 'largeUtf8')
        )
          invalid('Incompatible SQLite destination type for ' + f.name)
      }
    }
    const insert = db.prepare(
      'INSERT INTO ' +
        name +
        ' (' +
        fields.map((f) => quote(f.name)).join(',') +
        ') VALUES (' +
        fields.map(() => '?').join(',') +
        ')',
    )
    let count = 0n
    const values: SQLInputValue[] = []
    for await (const batch of data.batches) {
      let written = 0
      for (let i = 0; i < batch.numRows; i++) {
        for (let j = 0; j < fields.length; j++)
          values[j] = parameter(batch.columns[j]!.get(i), fields[j]!.type)
        // A single-row insert can affect zero rows under ON CONFLICT IGNORE.
        written += Number(insert.run(...values).changes)
      }
      checkAbort(signal)
      count += BigInt(written)
    }
    return count
  })
}

function connection(db: DatabaseSync, size: number, lookahead: number): DriverConnection {
  let manual = false
  // SQLite conflict policies can roll back the entire transaction, including all savepoints.
  function ensure() {
    if (manual && !db.isTransaction) db.exec('BEGIN')
  }
  return {
    statement(query) {
      if (typeof query !== 'string') unsupported('Substrait plans in SQLite')
      return statement(db, query, size, lookahead, ensure)
    },
    ingest(request, data) {
      ensure()
      return ingest(db, request, data)
    },
    setAutoCommit(enable) {
      if (enable && db.isTransaction) db.exec('COMMIT')
      if (!enable) db.exec('BEGIN')
      manual = !enable
    },
    commit() {
      if (db.isTransaction) db.exec('COMMIT')
    },
    rollback() {
      if (db.isTransaction) db.exec('ROLLBACK')
    },
    close() {
      try {
        if (db.isTransaction) db.exec('ROLLBACK')
      } finally {
        db.close()
      }
    },
    ...metadata(db),
  }
}

let verified = false

// Probe in memory once so an incompatible runtime cannot create or mutate a user's file.
function verifyRuntime() {
  if (verified) return
  const db = new DatabaseSync(':memory:')
  try {
    const row = db.prepare('SELECT ?2 AS text_value, ?1 AS blob_value').get(new Uint8Array(0), 'a\0b')
    if (
      row?.text_value !== 'a\0b' ||
      !(row.blob_value instanceof Uint8Array) ||
      db.prepare('SELECT typeof(?) AS storage').get(row.blob_value)?.storage !== 'blob'
    )
      throw new Error('SQLite changed a text or binary value')
    verified = true
  } catch (cause) {
    throw new AdbcError(
      StatusCode.NotImplemented,
      'Embedded SQLite requires exact text, binary and numbered bindings. Use Node.js 24.16 or newer.',
      { cause },
    )
  } finally {
    db.close()
  }
}

export function sqlite(options: SqliteOptions = {}): AdbcDriver {
  const { filename = ':memory:', batchSize = 1024, inferenceRows = 1024, readOnly = false } = options
  if (!Number.isSafeInteger(batchSize) || batchSize < 1) invalid('batchSize must be a positive integer')
  if (!Number.isSafeInteger(inferenceRows) || inferenceRows < 1)
    invalid('inferenceRows must be a positive integer')
  return {
    name: 'SQLite',
    open: () => ({
      connect() {
        verifyRuntime()
        try {
          return connection(new DatabaseSync(filename, { readOnly }), batchSize, inferenceRows)
        } catch (cause) {
          return status(cause)
        }
      },
    }),
  }
}
