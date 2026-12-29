/** Numeric values from the ADBC C API. */
export enum StatusCode {
  Ok = 0,
  Unknown = 1,
  NotImplemented = 2,
  NotFound = 3,
  AlreadyExists = 4,
  InvalidArgument = 5,
  InvalidState = 6,
  InvalidData = 7,
  Integrity = 8,
  Internal = 9,
  Io = 10,
  Cancelled = 11,
  Timeout = 12,
  Unauthenticated = 13,
  Unauthorized = 14,
}

export interface ErrorDetails extends ErrorOptions {
  vendorCode?: number
  sqlState?: string
  details?: Readonly<Record<string, Uint8Array>>
}

export class AdbcError extends Error {
  override readonly name = 'AdbcError'
  readonly vendorCode: number | undefined
  readonly sqlState: string | undefined
  readonly details: Readonly<Record<string, Uint8Array>>

  constructor(
    readonly code: StatusCode,
    message: string,
    options: ErrorDetails = {},
  ) {
    super(message, options)
    this.vendorCode = options.vendorCode
    this.sqlState = options.sqlState
    this.details = options.details ?? {}
  }
}

export function checkAbort(signal: AbortSignal): void {
  if (!signal.aborted) return
  const timeout = signal.reason?.name === 'TimeoutError'
  throw new AdbcError(
    timeout ? StatusCode.Timeout : StatusCode.Cancelled,
    timeout ? 'Operation timed out' : 'Operation cancelled',
    { cause: signal.reason },
  )
}

export function asError(cause: unknown, signal?: AbortSignal): AdbcError {
  if (signal?.aborted) {
    try {
      checkAbort(signal)
    } catch (error) {
      return error as AdbcError
    }
  }
  if (cause instanceof AdbcError) return cause
  return new AdbcError(StatusCode.Unknown, cause instanceof Error ? cause.message : String(cause), { cause })
}

export function invalid(message: string): never {
  throw new AdbcError(StatusCode.InvalidArgument, message)
}

export function state(message: string): never {
  throw new AdbcError(StatusCode.InvalidState, message)
}

export function unsupported(feature: string): never {
  throw new AdbcError(StatusCode.NotImplemented, 'Driver does not support ' + feature)
}
