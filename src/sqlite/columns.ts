import { decimal, field, schema, timestamp, type DataType, type Schema } from 'arrow-typescript'
import type { SQLInputValue, SQLOutputValue, StatementColumnMetadata } from 'node:sqlite'
import { AdbcError, StatusCode, invalid, unsupported } from '../errors.js'

export function quote(name: string): string {
  if (!name || name.includes('\0')) invalid('Expected a nonempty SQLite identifier without NUL')
  return '"' + name.replaceAll('"', '""') + '"'
}

export function declaration(type: DataType): string {
  switch (type) {
    case 'utf8':
    case 'largeUtf8':
      return 'TEXT'
    case 'binary':
    case 'largeBinary':
      return 'BLOB'
    case 'int64':
      return 'INTEGER'
    case 'int32':
    case 'int16':
    case 'int8':
    case 'uint8':
    case 'uint16':
    case 'uint32':
      return 'INTEGER_' + type
    case 'bool':
      return 'INTEGER_BOOL'
    case 'float32':
      return 'REAL_FLOAT32'
    case 'float64':
      return 'REAL'
  }
  if (typeof type === 'object') {
    if (type.kind === 'decimal')
      return (
        'TEXT_DECIMAL_' + type.precision + '_' + String(type.scale).replace('-', 'N') + '_' + type.bitWidth
      )
    if (type.kind === 'timestamp' && (type.timezone === undefined || type.timezone === 'UTC'))
      return 'INTEGER_TIMESTAMP_' + type.unit + (type.timezone ? '_UTC' : '')
  }
  return unsupported('SQLite ingestion of ' + JSON.stringify(type))
}

function declared(name: string | null): DataType | undefined {
  const value = (name ?? '').toUpperCase()
  const time = /^INTEGER_TIMESTAMP_(S|MS|US|NS)(_UTC)?$/.exec(value)
  if (time) return timestamp(time[1]!.toLowerCase() as 's' | 'ms' | 'us' | 'ns', time[2] ? 'UTC' : undefined)
  const dec = /^TEXT_DECIMAL_(\d+)_(N?\d+)_(32|64|128|256)$/.exec(value)
  if (dec)
    return decimal(Number(dec[1]), Number(dec[2]!.replace('N', '-')), Number(dec[3]) as 32 | 64 | 128 | 256)
  if (/^INTEGER_(U?INT(8|16|32))$/.test(value)) return value.slice(8).toLowerCase() as DataType
  if (value === 'INTEGER_BOOL') return 'bool'
  if (value === 'REAL_FLOAT32') return 'float32'
  if (value.includes('INT')) return 'int64'
  if (/CHAR|CLOB|TEXT/.test(value)) return 'utf8'
  if (value.includes('BLOB')) return 'binary'
  if (/REAL|FLOA|DOUB/.test(value)) return 'float64'
}

export type SqlRow = readonly SQLOutputValue[]
export function layout(
  columns: Pick<StatementColumnMetadata, 'name' | 'type'>[],
  sample: readonly SqlRow[] = [],
  resultSchema?: Schema,
): Schema {
  return schema(
    columns.map(({ name, type }, index) => {
      const known = declared(type)
      if (known) return field(name, known)
      let inferred: DataType = 'null'
      for (const row of sample) {
        const value = row[index]
        if (value == null) continue
        const kind =
          typeof value === 'string'
            ? 'utf8'
            : typeof value === 'bigint'
              ? 'int64'
              : typeof value === 'number'
                ? 'float64'
                : 'binary'
        if (inferred === 'null' || (inferred === 'int64' && kind === 'float64')) inferred = kind
      }
      // Empty results and leading nulls give SQLite no runtime type to report.
      return field(name, inferred === 'null' ? resultSchema?.fields[index]?.type ?? inferred : inferred)
    }),
  )
}

export function cell(value: SQLOutputValue | undefined, type: DataType, name: string): unknown {
  if (value == null) return null
  if (type === 'binary' && value instanceof Uint8Array) return value
  if (type === 'utf8' && typeof value === 'string') return value
  if (
    typeof type === 'object' &&
    type.kind === 'decimal' &&
    typeof value === 'string' &&
    /^-?\d+$/.test(value)
  )
    return BigInt(value)
  if (typeof value === 'bigint') {
    if (type === 'int64' || (typeof type === 'object' && type.kind === 'timestamp')) return value
    if (type === 'bool' && (value === 0n || value === 1n)) return value === 1n
    if (
      typeof type === 'string' &&
      /^(?:u?int(?:8|16|32)|float(?:32|64))$/.test(type) &&
      Number.isSafeInteger(Number(value))
    )
      return Number(value)
  }
  if ((type === 'float64' || type === 'float32') && typeof value === 'number') return value
  throw new AdbcError(
    StatusCode.InvalidData,
    'SQLite value in ' + name + ' does not match ' + JSON.stringify(type),
  )
}

export function parameter(value: unknown, type: DataType): SQLInputValue {
  if (value === null || value instanceof Uint8Array || typeof value === 'string') return value
  if (typeof value === 'boolean') return value ? 1n : 0n
  if (typeof type === 'object' && type.kind === 'decimal' && typeof value === 'bigint') return String(value)
  if (typeof value === 'bigint' && BigInt.asIntN(64, value) === value) return value
  if (typeof value === 'number' && Number.isFinite(value))
    return typeof type === 'string' && /^u?int/.test(type) ? BigInt(value) : value
  return invalid('Value cannot be bound to a SQLite parameter')
}
