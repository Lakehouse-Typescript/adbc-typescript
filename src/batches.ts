import { RecordBatch, Table, schemaEquals, type Schema, type Vector } from 'arrow-typescript'
import type { Awaitable, Batches, BatchSource, BindInput, DriverResult } from './driver.js'
import { AdbcError, StatusCode, asError, checkAbort, invalid, state } from './errors.js'

function isVector(column: Vector): boolean {
  if (
    typeof column?.get !== 'function' || typeof column.isValid !== 'function' ||
    typeof column.slice !== 'function' || typeof column.compact !== 'function' ||
    !Number.isSafeInteger(column.length) || !Number.isSafeInteger(column.nullCount) ||
    column.nullCount < 0 || column.nullCount > column.length
  ) {
    return false
  }
  const { type } = column
  if (typeof type !== 'object' || !('child' in type || 'fields' in type)) {
    return true
  }
  const fields = 'fields' in type ? type.fields : [type.child]
  const { children } = column
  return children.length === fields.length && fields.every((field, i) => {
    const child = children[i]
    return !!child && schemaEquals(child.type, field.type) && isVector(child)
  })
}

// A second installation has distinct constructors. Recheck its columns with
// the local Arrow constructor and keep slices, dictionaries and buffers intact.
function adopt(batch: RecordBatch, schema: Schema): RecordBatch {
  try {
    if (
      !Array.isArray(batch.columns) ||
      !Number.isSafeInteger(batch.numRows) ||
      batch.numCols !== schema.fields.length ||
      typeof batch.get !== 'function' ||
      typeof batch.getChildAt !== 'function' ||
      typeof batch.slice !== 'function' ||
      typeof batch[Symbol.iterator] !== 'function'
    ) {
      throw new TypeError('Expected an Arrow record batch')
    }
    for (const column of batch.columns) {
      if (!isVector(column)) {
        throw new TypeError('Expected an Arrow vector')
      }
    }
    return new RecordBatch(schema, batch.columns, batch.numRows, batch.metadata)
  } catch (cause) {
    throw new AdbcError(StatusCode.InvalidData, 'Invalid Arrow record batch', { cause })
  }
}

function validate(batch: RecordBatch, schema: Schema): RecordBatch {
  if (!batch || !schemaEquals(batch.schema, schema)) {
    throw new AdbcError(StatusCode.InvalidData, 'Record batch does not match the stream schema')
  }
  return batch instanceof RecordBatch ? batch : adopt(batch, schema)
}

function inputBatches(input: BindInput): Batches {
  if ('batches' in input) {
    return input.batches
  }
  // A direct batch iterates over rows, even when it comes from another Arrow install.
  if (input instanceof RecordBatch || ('columns' in input && !(Symbol.asyncIterator in input))) {
    return [input]
  }
  return input
}

export function source(input: BindInput, signal: AbortSignal): BatchSource {
  if (!input?.schema?.fields) invalid('Expected an Arrow batch, table or stream with a schema')
  const { schema } = input
  const batches = inputBatches(input)
  if (
    !batches ||
    typeof batches !== 'object' ||
    !(Symbol.iterator in batches || Symbol.asyncIterator in batches)
  ) {
    invalid('Expected iterable Arrow batches')
  }
  async function* checked() {
    checkAbort(signal)
    for await (const batch of batches) {
      checkAbort(signal)
      yield validate(batch, schema)
    }
    checkAbort(signal)
  }
  return { schema, batches: checked() }
}

/** A forward-only result. Breaking out of for-await releases the driver cursor. */
export class BatchReader implements AsyncIterableIterator<RecordBatch>, AsyncDisposable {
  readonly schema: Schema
  readonly rowsAffected: bigint
  readonly #iterator: Iterator<RecordBatch> | AsyncIterator<RecordBatch>
  #closing?: Promise<void>
  #reading = false

  /** @internal */
  constructor(
    private readonly result: DriverResult,
    private readonly signal: AbortSignal,
    private readonly release: () => Awaitable<void>,
  ) {
    this.schema = result.schema
    this.rowsAffected = result.rowsAffected ?? -1n
    const batches = result.batches
    this.#iterator =
      Symbol.asyncIterator in batches ? batches[Symbol.asyncIterator]() : batches[Symbol.iterator]()
    signal.addEventListener('abort', this.#abort, { once: true })
  }

  #abort = () => {
    void this.close().catch(() => {})
  }

  get closed(): boolean {
    return !!this.#closing
  }

  [Symbol.asyncIterator](): this {
    return this
  }

  async next(): Promise<IteratorResult<RecordBatch>> {
    checkAbort(this.signal)
    if (this.closed) return { done: true, value: undefined }
    if (this.#reading) state('A batch read is already in progress')
    this.#reading = true
    try {
      const item = await this.#iterator.next()
      checkAbort(this.signal)
      if (item.done || this.closed) return await this.return()
      const value = validate(item.value, this.schema)
      return value === item.value ? item : { done: false, value }
    } catch (cause) {
      const error = asError(cause, this.signal)
      await this.close().catch(() => {})
      throw error
    } finally {
      this.#reading = false
    }
  }

  async readAll(): Promise<Table> {
    const batches: RecordBatch[] = []
    for await (const batch of this) batches.push(batch)
    return new Table(this.schema, batches)
  }

  async return(): Promise<IteratorReturnResult<undefined>> {
    await this.close()
    return { done: true, value: undefined }
  }

  close(): Promise<void> {
    return (this.#closing ??= this.#finish().catch((cause) => {
      throw asError(cause)
    }))
  }

  async #finish(): Promise<void> {
    this.signal.removeEventListener('abort', this.#abort)
    try {
      await this.#iterator.return?.()
    } finally {
      try {
        await this.result.close?.()
      } finally {
        await this.release()
      }
    }
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close()
  }
}
