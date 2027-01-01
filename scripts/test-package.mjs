import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'

const root = fileURLToPath(new URL('..', import.meta.url))
const pkg = JSON.parse(await readFile(join(root, 'package.json'), 'utf8'))
const dir = await mkdtemp(join(tmpdir(), 'adbc-consumer-'))
const npm = process.platform === 'win32' ? 'npm.cmd' : 'npm'
function run(command, args, cwd = dir, env = process.env) {
  return execFileSync(command, args, { cwd, encoding: 'utf8', env, stdio: ['ignore', 'pipe', 'inherit'] })
}
function install(...packages) {
  run(npm, ['install', '--ignore-scripts', '--no-audit', '--no-fund', '--prefer-offline', ...packages])
}
try {
  const [{ filename, files }] = JSON.parse(
    run(npm, ['pack', '--silent', '--json', '--pack-destination', dir], root),
  )
  const packed = new Set(files.map((file) => file.path))
  for (const path of ['LICENSE', 'README.md', 'FEATURES.md', 'examples/demo.mjs'])
    assert.ok(packed.has(path), path)
  for (const entry of Object.values(pkg.exports)) {
    for (const path of typeof entry === 'string' ? [entry] : Object.values(entry))
      assert.ok(packed.has(path.slice(2)), 'Missing public export ' + path)
  }

  await writeFile(join(dir, 'package.json'), '{"private":true,"type":"module"}')
  install('./' + filename, 'arrow-typescript@' + pkg.peerDependencies['arrow-typescript'])
  const require = createRequire(join(dir, 'package.json'))
  for (const name of Object.keys(pkg.peerDependenciesMeta))
    assert.throws(() => require.resolve(name), { code: 'MODULE_NOT_FOUND' })
  const demo = 'node_modules/adbc-typescript/examples/demo.mjs'
  const output = run(process.execPath, [demo], dir, { ...process.env, ADBC_DUCKDB_DRIVER: '' })
  assert.match(output, /SQLite to SQLite .*3 orders .*2 Arrow batches/)
  assert.match(output, /Berlin 1800 9007199254740995/)

  const optional = Object.keys(pkg.peerDependenciesMeta).map(
    (name) => name + '@' + pkg.peerDependencies[name],
  )
  install(...optional, '@types/node@' + pkg.devDependencies['@types/node'])
  await writeFile(
    join(dir, 'tsconfig.json'),
    JSON.stringify({
      compilerOptions: {
        target: 'ES2022',
        module: 'NodeNext',
        strict: true,
        types: ['node'],
        noUncheckedIndexedAccess: true,
        exactOptionalPropertyTypes: true,
        verbatimModuleSyntax: true,
      },
      include: ['consumer.mts'],
    }),
  )
  await writeFile(
    join(dir, 'consumer.mts'),
    `
import assert from 'node:assert/strict'
import { FlightServer, FlightSqlService, FlightInfo, FlightEndpoint,
  flightSchemaToIpc, ticket, encodeFlightBatches } from 'arrow-flight'
import { tableFromArrays, type Table } from 'arrow-typescript'
import { openDatabase, transfer, type AdbcDriver, type TransferOptions, type TransferResult } from 'adbc-typescript'
import { sqlite } from 'adbc-typescript/sqlite'
import { flightSql } from 'adbc-typescript/flightsql'
import { duckdb, native, postgresql } from 'adbc-typescript/native'

const drivers: AdbcDriver[] = [duckdb('duckdb'), native({ driver:'sqlite' }), postgresql('postgresql:///orders')]
assert.ok(drivers.every(driver => typeof driver.open === 'function'))
const data = tableFromArrays({ id:[-9223372036854775808n,9007199254740993n], city:[null,'東京'] })
const server = new FlightServer(new FlightSqlService({
  getFlightInfo() {
    return FlightInfo.create({ schema:flightSchemaToIpc(data.schema),
      endpoint:[FlightEndpoint.create({ ticket:ticket('rows') })] })
  },
  doGet() { return encodeFlightBatches(data.batches) },
}))
const port = await server.start('127.0.0.1:0')
const source = await openDatabase(flightSql('127.0.0.1:' + port))
const target = await openDatabase(sqlite())
try {
  const from = await source.connect()
  const to = await target.connect()
  const options: TransferOptions = { signal: new AbortController().signal }
  const result: TransferResult = await transfer(from,'SELECT id, city FROM orders',to,'orders',options)
  assert.deepEqual(result,{ rowsRead:2n, rowsAffected:2n, batchCount:1 })
  const orders: Table = await to.query('SELECT id, city FROM orders ORDER BY id')
  assert.deepEqual(orders.toArray(),data.toArray())
} finally {
  try { await Promise.all([source.close(),target.close()]) }
  finally { await server.close() }
}
`,
  )
  run(process.execPath, [join(root, 'node_modules/typescript/bin/tsc'), '-p', dir])
  run(process.execPath, ['consumer.mjs'])
  if (process.env.ADBC_DUCKDB_DRIVER)
    assert.match(run(process.execPath, [demo]), /SQLite to DuckDB .*3 orders .*2 Arrow batches/)
  console.log('Verified SQLite-only install, typed driver exports and Flight SQL to SQLite transfer')
} finally {
  await rm(dir, { recursive: true, force: true })
}
