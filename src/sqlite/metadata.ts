import { field, list, mapType, schema, struct, tableFromRows, union } from 'arrow-typescript'
import type { DatabaseSync } from 'node:sqlite'
import { InfoCode, ObjectDepth, type DriverConnection } from '../driver.js'
import { AdbcError, StatusCode, invalid } from '../errors.js'
import { layout, quote } from './columns.js'

const text = (name: string, nullable = true) => field(name, 'utf8', nullable)
const usage = struct([
  text('fk_catalog'),
  text('fk_db_schema'),
  text('fk_table', false),
  text('fk_column_name', false),
])
const constraint = struct([
  text('constraint_name'),
  text('constraint_type', false),
  field('constraint_column_names', list('utf8'), false),
  field('constraint_column_usage', list(usage)),
])
const column = struct([
  text('column_name', false),
  field('ordinal_position', 'int32'),
  text('remarks'),
  field('xdbc_data_type', 'int16'),
  text('xdbc_type_name'),
  field('xdbc_column_size', 'int32'),
  field('xdbc_decimal_digits', 'int16'),
  field('xdbc_num_prec_radix', 'int16'),
  field('xdbc_nullable', 'int16'),
  text('xdbc_column_def'),
  field('xdbc_sql_data_type', 'int16'),
  field('xdbc_datetime_sub', 'int16'),
  field('xdbc_char_octet_length', 'int32'),
  text('xdbc_is_nullable'),
  text('xdbc_scope_catalog'),
  text('xdbc_scope_schema'),
  text('xdbc_scope_table'),
  field('xdbc_is_autoincrement', 'bool'),
  field('xdbc_is_generatedcolumn', 'bool'),
])
const table = struct([
  text('table_name', false),
  text('table_type', false),
  field('table_columns', list(column)),
  field('table_constraints', list(constraint)),
])
const dbSchema = struct([text('db_schema_name'), field('db_schema_tables', list(table))])
const objects = schema([text('catalog_name'), field('catalog_db_schemas', list(dbSchema))])
const info = schema([
  field('info_name', 'uint32', false),
  field(
    'info_value',
    union('denseUnion', [
      text('string_value'),
      field('bool_value', 'bool'),
      field('int64_value', 'int64'),
      field('int32_bitmask', 'int32'),
      field('string_list', list('utf8')),
      field('int32_to_int32_list_map', mapType('int32', list('int32'))),
    ]),
  ),
])
interface Column {
  name: string
  type: string
  cid: number
  notnull: number
  pk: number
  dflt_value: string | null
  hidden: number
}

export function metadata(
  db: DatabaseSync,
): Pick<DriverConnection, 'getTableTypes' | 'getObjects' | 'getInfo' | 'getTableSchema'> {
  function columns(catalog: string, name: string): Column[] {
    return db
      .prepare('SELECT * FROM pragma_table_xinfo(?, ?) WHERE hidden <> 1 ORDER BY cid')
      .all(name, catalog) as unknown as Column[]
  }
  return {
    getTableTypes: () =>
      tableFromRows([{ table_type: 'table' }, { table_type: 'view' }], schema([text('table_type', false)])),
    getTableSchema({ tableName, catalog = 'main', dbSchema }) {
      const fields = dbSchema ? [] : columns(catalog, tableName)
      if (!fields.length) throw new AdbcError(StatusCode.NotFound, 'Unknown table ' + tableName)
      return schema(layout(fields).fields.map((f, i) => field(f.name, f.type, !fields[i]!.notnull)))
    },
    getInfo(codes) {
      const version = db.prepare('SELECT sqlite_version() AS v').get()!.v
      const values = new Map<number, unknown>([
        [InfoCode.VendorName, 'SQLite'],
        [InfoCode.VendorVersion, version],
        [InfoCode.VendorSql, true],
        [InfoCode.VendorSubstrait, false],
        [InfoCode.DriverName, 'SQLite TypeScript'],
        [InfoCode.DriverVersion, '0.1.0'],
        [InfoCode.DriverAdbcVersion, 1001000n],
      ])
      return tableFromRows(
        [...values]
          .filter(([code]) => !codes || codes.includes(code))
          .map(([code, value]) => ({
            info_name: code,
            info_value: { typeId: typeof value === 'string' ? 0 : typeof value === 'boolean' ? 1 : 2, value },
          })),
        info,
      )
    },
    getObjects({ depth = ObjectDepth.All, catalog, dbSchema, tableName, tableType, columnName }) {
      if (![0, 1, 2, 3].includes(depth)) invalid('Invalid object depth')
      const like = db.prepare('SELECT ? LIKE ? AS ok')
      function matches(name: string, pattern?: string) {
        return pattern === undefined || !!like.get(name, pattern)!.ok
      }
      function tables(catalog: string) {
        const names = db
          .prepare(
            'SELECT name,type FROM ' +
              quote(catalog) +
              ".sqlite_schema WHERE type IN ('table','view') AND name NOT GLOB 'sqlite_*' ORDER BY name",
          )
          .all()
        return names
          .filter(
            (row) =>
              matches(String(row.name), tableName) &&
              (!tableType?.length || tableType.includes(String(row.type))),
          )
          .map((row) => {
            const base = { table_name: row.name, table_type: row.type }
            if (depth === ObjectDepth.Tables) return { ...base, table_columns: null, table_constraints: null }
            const fields = columns(catalog, String(row.name))
            const key = fields
              .filter((f) => f.pk)
              .sort((a, b) => a.pk - b.pk)
              .map((c) => c.name)
            const details = fields
              .filter((f) => matches(f.name, columnName))
              .map((f) => ({
                column_name: f.name,
                ordinal_position: f.cid + 1,
                xdbc_type_name: f.type,
                xdbc_nullable: f.notnull ? 0 : 1,
                xdbc_is_nullable: f.notnull ? 'NO' : 'YES',
                xdbc_column_def: f.dflt_value,
                xdbc_is_generatedcolumn: !!f.hidden,
              }))
            return {
              ...base,
              table_columns: details,
              table_constraints: key.length
                ? [{ constraint_type: 'PRIMARY KEY', constraint_column_names: key }]
                : [],
            }
          })
      }
      const catalogs = db
        .prepare('PRAGMA database_list')
        .all()
        .map((row) => String(row.name))
      return tableFromRows(
        catalogs
          .filter((name) => matches(name, catalog))
          .map((name) => ({
            catalog_name: name,
            catalog_db_schemas:
              depth === ObjectDepth.Catalogs
                ? null
                : matches('', dbSchema)
                  ? [
                      {
                        db_schema_name: '',
                        db_schema_tables: depth === ObjectDepth.Schemas ? null : tables(name),
                      },
                    ]
                  : [],
          })),
        objects,
      )
    },
  }
}
