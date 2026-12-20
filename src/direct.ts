import { Effect, Layer, ManagedRuntime, Option, Schema } from "effect"
import { HttpServerRequest } from "effect/http"
import type { RawBatchCall, RpcBatchDescriptor, RpcBatchOutcome, RpcBatchResults } from "./client.ts"
import { runProcedure } from "./handler.ts"
import { EntityPoolCollector, InvalidInputError, RpcRequest, flattenRouter, type AnyProcedure, type EntityRecord, type InferProcedureError, type InferProcedureInput, type InferProcedureOutput, type InferProcedureServices, type InferRouterServices, type Procedure, type Router } from "./procedure.ts"

export class ProcedureNotFoundError extends Schema.TaggedError<ProcedureNotFoundError>()("ProcedureNotFoundError", {
  path: Schema.String,
  message: Schema.String
}) {
  static readonly httpStatus = 404
}

export interface DirectCallOptions {
  readonly headers?: HeadersInit | undefined
  readonly viewerId?: string | undefined
  readonly url?: string | undefined
  readonly onEntities?: ((entities: ReadonlyArray<EntityRecord>) => void | Promise<void>) | undefined
}

export interface DirectClientOptions<R = never> {
  readonly runtimeLayer?: Layer.Layer<R, any, never> | undefined
  readonly runtime?: ManagedRuntime.ManagedRuntime<R, any> | undefined
  readonly headers?: HeadersInit | (() => HeadersInit | Promise<HeadersInit>) | undefined
  readonly viewerId?: string | (() => string | undefined) | undefined
  readonly url?: string | undefined
  readonly onEntities?: ((entities: ReadonlyArray<EntityRecord>) => void | Promise<void>) | undefined
}

type IsOptionalInput<Input> = 0 extends 1 & Input ? false : [undefined] extends [Input] ? true : [Input] extends [void | undefined] ? true : false

type OptionalDirectCall<Input, Return> = IsOptionalInput<Input> extends true
  ? (input?: Input, options?: DirectCallOptions) => Return
  : (input: Input, options?: DirectCallOptions) => Return

type OptionalDirectDescriptor<Input, Output> = IsOptionalInput<Input> extends true
  ? (input?: Input) => RpcBatchDescriptor<Output>
  : (input: Input) => RpcBatchDescriptor<Output>

export type DirectProcedureClient<Input, Output, Errors, RemainingServices> =
  OptionalDirectCall<Input, Promise<Output>> & {
    readonly effect: OptionalDirectCall<Input, Effect.Effect<Output, Errors | InvalidInputError, RemainingServices>>
    readonly $call: OptionalDirectDescriptor<Input, Output>
  }

export type DirectRouterClient<TRouter extends Router, Provided> = {
  readonly [K in keyof TRouter]: TRouter[K] extends AnyProcedure
    ? DirectProcedureClient<
        InferProcedureInput<TRouter[K]>,
        InferProcedureOutput<TRouter[K]>,
        InferProcedureError<TRouter[K]>,
        Exclude<InferProcedureServices<TRouter[K]>, Provided>
      >
    : TRouter[K] extends Router ? DirectRouterClient<TRouter[K], Provided> : never
}

export type DirectClient<TRouter extends Router, Provided = never> = DirectRouterClient<TRouter, Provided> & {
  readonly $batch: {
    <const T extends Record<string, RpcBatchDescriptor<any>>>(calls: T, options?: DirectCallOptions): Promise<RpcBatchOutcome<RpcBatchResults<T>>>
    (calls: ReadonlyArray<RawBatchCall>, options?: DirectCallOptions): Promise<RpcBatchOutcome<Readonly<Record<string, unknown>>>>
  }
  readonly $batchEffect: {
    <const T extends Record<string, RpcBatchDescriptor<any>>>(calls: T, options?: DirectCallOptions): Effect.Effect<RpcBatchOutcome<RpcBatchResults<T>>, unknown, Exclude<InferRouterServices<TRouter>, Provided>>
    (calls: ReadonlyArray<RawBatchCall>, options?: DirectCallOptions): Effect.Effect<RpcBatchOutcome<Readonly<Record<string, unknown>>>, unknown, Exclude<InferRouterServices<TRouter>, Provided>>
  }
  readonly dispose: () => Promise<void>
}

const makeSyntheticRequest = (url: string, headers: Headers): { readonly webReq: Request; readonly httpReq: HttpServerRequest.HttpServerRequest } => {
  const webReq = new Request(url, { method: "POST", headers })
  return { webReq, httpReq: HttpServerRequest.fromWeb(webReq) }
}

/** Execute a single `effect-auto-rpc` procedure directly in-process (zero HTTP, zero JSON serialization) with full typed `E` & `R`. */
export const callProcedure = <I, O, E, R, W = I>(
  proc: Procedure<I, O, E, R, W>,
  input: W,
  options: DirectCallOptions & { readonly path?: string | undefined } = {}
): Effect.Effect<O, E | InvalidInputError, R> =>
  Effect.gen(function* () {
    const path = options.path ?? "direct"
    const headers = new Headers(options.headers)
    const viewerId = Option.fromNullishOr(options.viewerId ?? headers.get("x-viewer-id"))
    const { webReq, httpReq } = makeSyntheticRequest(options.url ?? `http://localhost/rpc/${path}`, headers)
    const collector = yield* EntityPoolCollector.make
    const output = yield* (runProcedure(proc, input, path) as Effect.Effect<O, E | InvalidInputError, any>).pipe(
      Effect.provideService(RpcRequest, { request: webReq, headers, path, viewerId, annotations: proc.annotations }),
      Effect.provideService(EntityPoolCollector, collector),
      Effect.provideService(HttpServerRequest.HttpServerRequest, httpReq)
    )
    const entities = yield* collector.drain
    if (entities.length > 0 && options.onEntities) {
      yield* Effect.promise(() => Promise.resolve(options.onEntities!(entities)))
    }
    return output
  }) as Effect.Effect<O, E | InvalidInputError, R>

/** Create an in-process zero-HTTP typed direct caller (inspired by Effect's `RpcTest.makeClient`) for fast tests and server-to-server calls. */
export function createDirectClient<TRouter extends Router, R = never>(
  appRouter: TRouter,
  options: DirectClientOptions<R> = {}
): DirectClient<TRouter, R> {
  const procedures = flattenRouter(appRouter)
  const ownsRuntime = options.runtime === undefined && options.runtimeLayer !== undefined
  const runtime = options.runtime ?? (options.runtimeLayer !== undefined ? ManagedRuntime.make(options.runtimeLayer) : undefined)
  const baseUrl = (options.url ?? "http://localhost/rpc").replace(/\/+$/, "")

  const resolveHeaders = async (override?: HeadersInit): Promise<Headers> => {
    const base = typeof options.headers === "function" ? await options.headers() : options.headers
    const headers = new Headers(base)
    if (override !== undefined) new Headers(override).forEach((v, k) => headers.set(k, v))
    return headers
  }

  const resolveViewer = (override?: string): string | undefined =>
    override ?? (typeof options.viewerId === "function" ? options.viewerId() : options.viewerId)

  const runWithRuntime = <A, E>(eff: Effect.Effect<A, E, any>): Promise<A> =>
    runtime !== undefined ? runtime.runPromise(eff as Effect.Effect<A, E, R>) : Effect.runPromise(eff as Effect.Effect<A, E, never>)

  const makeSingleEffect = (path: string, proc: AnyProcedure, input: unknown, callOpts?: DirectCallOptions): Effect.Effect<any, any, any> =>
    Effect.gen(function* () {
      const headers = yield* Effect.promise(() => resolveHeaders(callOpts?.headers))
      const viewerId = resolveViewer(callOpts?.viewerId)
      const onEntities = callOpts?.onEntities ?? options.onEntities
      const eff = callProcedure(proc, input, {
        path,
        headers,
        viewerId,
        url: callOpts?.url ?? `${baseUrl}/${path}`,
        onEntities
      })
      return yield* (options.runtimeLayer !== undefined ? eff.pipe(Effect.provide(options.runtimeLayer)) : eff)
    })

  const makeBatchEffect = (
    callsInput: Record<string, RpcBatchDescriptor<any>> | ReadonlyArray<RawBatchCall>,
    callOpts?: DirectCallOptions
  ): Effect.Effect<RpcBatchOutcome<any>, any, any> =>
    Effect.gen(function* () {
      const headers = yield* Effect.promise(() => resolveHeaders(callOpts?.headers))
      const viewerId = Option.fromNullishOr(resolveViewer(callOpts?.viewerId) ?? headers.get("x-viewer-id"))
      const { webReq, httpReq } = makeSyntheticRequest(callOpts?.url ?? `${baseUrl}/__batch`, headers)
      const collector = yield* EntityPoolCollector.make
      const rawCalls: ReadonlyArray<RawBatchCall> = Array.isArray(callsInput)
        ? callsInput
        : Object.entries(callsInput).map(([id, d]) => ({ id, path: d.path, input: d.input }))

      const entries = yield* Effect.forEach(
        rawCalls,
        (call) =>
          Effect.gen(function* () {
            const proc = procedures.get(call.path)
            if (proc === undefined) {
              return yield* Effect.fail(new ProcedureNotFoundError({ path: call.path, message: `Procedure '${call.path}' not found` }))
            }
            const value = yield* runProcedure(proc, call.input, call.path).pipe(
              Effect.provideService(RpcRequest, { request: webReq, headers, path: call.path, viewerId, annotations: proc.annotations }),
              Effect.provideService(EntityPoolCollector, collector),
              Effect.provideService(HttpServerRequest.HttpServerRequest, httpReq)
            )
            return [call.id, value] as const
          }),
        { concurrency: "unbounded" }
      )

      const entities = yield* collector.drain
      const onEntities = callOpts?.onEntities ?? options.onEntities
      if (entities.length > 0 && onEntities) yield* Effect.promise(() => Promise.resolve(onEntities(entities)))
      return { results: Object.fromEntries(entries), entities } satisfies RpcBatchOutcome<any>
    }).pipe((eff) => (options.runtimeLayer !== undefined ? eff.pipe(Effect.provide(options.runtimeLayer)) : eff))

  const makeProxy = (segments: ReadonlyArray<string>): unknown => {
    const path = segments.join("/")
    const callable = (input?: unknown, callOpts?: DirectCallOptions) => {
      const proc = procedures.get(path)
      if (proc === undefined) return Promise.reject(new Error(`Procedure '${path}' not found`))
      return runWithRuntime(makeSingleEffect(path, proc, input, callOpts))
    }
    return new Proxy(callable, {
      get(_target, prop) {
        if (prop === "then" || prop === "catch" || prop === "finally" || typeof prop === "symbol") return undefined
        if (segments.length === 0 && prop === "dispose") return async () => { if (ownsRuntime && runtime !== undefined) await runtime.dispose() }
        if (segments.length === 0 && prop === "$batch") return (calls: any, callOpts?: DirectCallOptions) => runWithRuntime(makeBatchEffect(calls, callOpts))
        if (segments.length === 0 && prop === "$batchEffect") return (calls: any, callOpts?: DirectCallOptions) => makeBatchEffect(calls, callOpts)
        if (prop === "effect") {
          return (input?: unknown, callOpts?: DirectCallOptions) => {
            const proc = procedures.get(path)
            if (proc === undefined) return Effect.die(new Error(`Procedure '${path}' not found`))
            return makeSingleEffect(path, proc, input, callOpts)
          }
        }
        if (prop === "$call") return (input?: unknown): RpcBatchDescriptor => ({ _tag: "RpcBatchDescriptor", path, input })
        return makeProxy([...segments, String(prop)])
      }
    })
  }

  return makeProxy([]) as DirectClient<TRouter, R>
}
