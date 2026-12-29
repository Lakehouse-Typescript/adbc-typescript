import { RecordBatch, Table, schemaEquals, type Schema } from 'arrow-typescript'
import type { Awaitable, BatchSource, BindInput, DriverResult } from './driver.js'
import { AdbcError, StatusCode, asError, checkAbort, invalid, state } from './errors.js'

function validate(batch: RecordBatch, schema: Schema): void {
  if (!(batch instanceof RecordBatch) || !schemaEquals(batch.schema, schema)) {
    throw new AdbcError(StatusCode.InvalidData, 'Record batch does not match the stream schema')
  }
}

export function source(input: BindInput, signal: AbortSignal): BatchSource {
  if (!input?.schema?.fields) invalid('Expected an Arrow batch, table or stream with a schema')
  const { schema } = input
  const batches = input instanceof RecordBatch ? [input] : 'batches' in input ? input.batches : input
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
      validate(batch, schema)
      yield batch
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
      validate(item.value, this.schema)
      return item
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
