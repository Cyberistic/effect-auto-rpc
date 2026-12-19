import { Effect, Predicate as P, Schema } from "effect"
import { containsFile, deserializeEnvelope, encodeMultipartBody, serializeEnvelope, type WireEnvelope } from "./envelope.ts"
import type { BatchResponsePayload } from "./handler.ts"
import type { AnyProcedure, EntityRecord, InferProcedureError, InferProcedureInput, InferProcedureOutput, Router } from "./procedure.ts"

/** Typed client-side RPC failure carrying HTTP status, remote `_tag`, and structured error data. */
export class RpcClientError extends Schema.TaggedError<RpcClientError>()("RpcClientError", {
  status: Schema.Number,
  code: Schema.String,
  remoteTag: Schema.optional(Schema.String),
  message: Schema.String,
  data: Schema.Unknown,
  path: Schema.String
}) {}

export interface RpcCallOptions {
  readonly headers?: HeadersInit | undefined
  readonly signal?: AbortSignal | undefined
  readonly viewerId?: string | undefined
}

export interface RpcClientOptions {
  readonly url: string
  readonly fetch?: ((input: RequestInfo | URL, init?: RequestInit) => Promise<Response>) | undefined
  readonly headers?: HeadersInit | (() => HeadersInit | Promise<HeadersInit>) | undefined
  readonly onEntities?: ((entities: ReadonlyArray<EntityRecord>) => void | Promise<void>) | undefined
  readonly viewerId?: string | (() => string | undefined) | undefined
}

export interface RpcBatchDescriptor<Output = unknown> {
  readonly _tag: "RpcBatchDescriptor"
  readonly path: string
  readonly input: unknown
  readonly _output?: Output
}
export interface RawBatchCall { readonly id: string; readonly path: string; readonly input?: unknown }
export type RpcBatchResults<T extends Record<string, RpcBatchDescriptor<any>>> = { readonly [K in keyof T]: T[K] extends RpcBatchDescriptor<infer O> ? O : unknown }
export interface RpcBatchOutcome<T> { readonly results: T; readonly entities: ReadonlyArray<EntityRecord> }

type OptionalCall<Input, Return> = [Input] extends [void | undefined] ? (input?: Input, options?: RpcCallOptions) => Return : (input: Input, options?: RpcCallOptions) => Return
type OptionalDescriptor<Input, Output> = [Input] extends [void | undefined] ? (input?: Input) => RpcBatchDescriptor<Output> : (input: Input) => RpcBatchDescriptor<Output>

export type RpcProcedureClient<Input, Output, _Errors = never> = OptionalCall<Input, Promise<Output>> & {
  readonly effect: OptionalCall<Input, Effect.Effect<Output, RpcClientError>>
  readonly $call: OptionalDescriptor<Input, Output>
}
export type RpcRouterClient<R extends Router> = {
  readonly [K in keyof R]: R[K] extends AnyProcedure
    ? RpcProcedureClient<InferProcedureInput<R[K]>, InferProcedureOutput<R[K]>, InferProcedureError<R[K]>>
    : R[K] extends Router ? RpcRouterClient<R[K]> : never
}
export type RpcClient<R extends Router> = RpcRouterClient<R> & {
  readonly $batch: {
    <const T extends Record<string, RpcBatchDescriptor<any>>>(calls: T, options?: RpcCallOptions): Promise<RpcBatchOutcome<RpcBatchResults<T>>>
    (calls: ReadonlyArray<RawBatchCall>, options?: RpcCallOptions): Promise<RpcBatchOutcome<Readonly<Record<string, unknown>>>>
  }
  readonly $batchEffect: {
    <const T extends Record<string, RpcBatchDescriptor<any>>>(calls: T, options?: RpcCallOptions): Effect.Effect<RpcBatchOutcome<RpcBatchResults<T>>, RpcClientError>
    (calls: ReadonlyArray<RawBatchCall>, options?: RpcCallOptions): Effect.Effect<RpcBatchOutcome<Readonly<Record<string, unknown>>>, RpcClientError>
  }
}

const mergeHeaders = async (base: RpcClientOptions["headers"], override?: HeadersInit): Promise<Headers> => {
  const headers = new Headers(typeof base === "function" ? await base() : base)
  if (override !== undefined) new Headers(override).forEach((v, k) => headers.set(k, v))
  return headers
}

const toClientError = (status: number, path: string, payload: unknown): RpcClientError => {
  const rec = P.isObject(payload) ? (payload as Record<string, unknown>) : undefined
  const remoteTag = rec && P.isString(rec._tag) ? rec._tag : undefined
  const code = rec && P.isString(rec.code) ? rec.code : (remoteTag ?? `HTTP_${status}`)
  const message = rec && P.isString(rec.message) ? rec.message : `RPC call '${path}' failed (${code})`
  return new RpcClientError({ status, code, ...(remoteTag !== undefined ? { remoteTag } : {}), message, data: payload, path })
}

const parseResponseJson = async (res: Response): Promise<unknown> => {
  const text = await res.text()
  if (text.trim().length === 0) return undefined
  try { return JSON.parse(text) as unknown } catch { return text }
}

const wrapNetworkError = (path: string) => (cause: unknown): RpcClientError =>
  cause instanceof RpcClientError
    ? cause
    : new RpcClientError({ status: 0, code: "NETWORK_ERROR", message: cause instanceof Error ? cause.message : String(cause), data: cause, path })

const decodeEntities = (raw: unknown, meta: unknown): ReadonlyArray<EntityRecord> =>
  Array.isArray(raw)
    ? (Array.isArray(meta) && meta.length > 0 ? deserializeEnvelope({ json: raw, meta: meta as WireEnvelope["meta"] }) : raw) as ReadonlyArray<EntityRecord>
    : []

/** Create a zero-overhead typed Effect + Promise RPC client for any `effect-auto-rpc` router. */
export const createRpcClient = <TRouter extends Router>(options: RpcClientOptions): RpcClient<TRouter> => {
  const baseUrl = options.url.replace(/\/+$/, "")
  const fetchImpl = options.fetch ?? globalThis.fetch
  const getViewer = (override?: string) => override ?? (typeof options.viewerId === "function" ? options.viewerId() : options.viewerId)

  const invokeSingle = (path: string, input: unknown, callOpts?: RpcCallOptions): Effect.Effect<unknown, RpcClientError> =>
    Effect.tryPromise({
      try: async (signal) => {
        const headers = await mergeHeaders(options.headers, callOpts?.headers)
        const viewerId = getViewer(callOpts?.viewerId)
        if (viewerId !== undefined && !headers.has("x-viewer-id")) headers.set("x-viewer-id", viewerId)
        const isMulti = containsFile(input)
        if (isMulti) headers.delete("content-type")
        else if (!headers.has("content-type")) headers.set("content-type", "application/json")

        const res = await fetchImpl(`${baseUrl}/${path}`, {
          method: "POST",
          headers,
          body: isMulti ? encodeMultipartBody(input) : JSON.stringify(serializeEnvelope(input)),
          signal: callOpts?.signal ?? signal
        })
        const payload = await parseResponseJson(res)
        if (!res.ok) throw toClientError(res.status, path, payload)
        if (P.isObject(payload)) {
          const rec = payload as Record<string, unknown>
          const entities = decodeEntities(rec.entities, rec.entitiesMeta)
          if (entities.length > 0 && options.onEntities) {
            await options.onEntities(entities)
          }
          if ("json" in rec) return deserializeEnvelope(rec as unknown as WireEnvelope)
        }
        return payload
      },
      catch: wrapNetworkError(path)
    })

  const invokeBatch = (
    callsInput: Record<string, RpcBatchDescriptor<any>> | ReadonlyArray<RawBatchCall>,
    callOpts?: RpcCallOptions
  ): Effect.Effect<RpcBatchOutcome<any>, RpcClientError> =>
    Effect.tryPromise({
      try: async (signal) => {
        const headers = await mergeHeaders(options.headers, callOpts?.headers)
        if (!headers.has("content-type")) headers.set("content-type", "application/json")
        const viewerId = getViewer(callOpts?.viewerId)
        const rawCalls: ReadonlyArray<RawBatchCall> = Array.isArray(callsInput)
          ? callsInput
          : Object.entries(callsInput).map(([id, d]) => ({ id, path: d.path, input: d.input }))

        const res = await fetchImpl(`${baseUrl}/__batch`, {
          method: "POST",
          headers,
          body: JSON.stringify({
            ...(viewerId !== undefined ? { viewerId } : {}),
            calls: rawCalls.map((c) => ({ id: c.id, path: c.path, ...(c.input !== undefined ? { input: serializeEnvelope(c.input) } : {}) }))
          }),
          signal: callOpts?.signal ?? signal
        })
        const payload = await parseResponseJson(res)
        if (!res.ok) throw toClientError(res.status, "__batch", payload)
        const batch = payload as BatchResponsePayload
        const entities = decodeEntities(batch.entities, batch.entitiesMeta)
        if (entities.length > 0 && options.onEntities) await options.onEntities(entities)
        const results: Record<string, unknown> = {}
        for (const item of batch.results) {
          if (!item.ok) throw toClientError(item.status, item.id, item.error)
          results[item.id] = deserializeEnvelope(item.data)
        }
        return { results, entities }
      },
      catch: wrapNetworkError("__batch")
    })

  const makeProxy = (segments: ReadonlyArray<string>): unknown => {
    const path = segments.join("/")
    const callable = (input?: unknown, callOpts?: RpcCallOptions) => Effect.runPromise(invokeSingle(path, input, callOpts))
    return new Proxy(callable, {
      get(_target, prop) {
        if (prop === "then" || prop === "catch" || prop === "finally" || typeof prop === "symbol") return undefined
        if (segments.length === 0 && prop === "$batch") return (calls: any, callOpts?: RpcCallOptions) => Effect.runPromise(invokeBatch(calls, callOpts))
        if (segments.length === 0 && prop === "$batchEffect") return invokeBatch
        if (prop === "effect") return (input?: unknown, callOpts?: RpcCallOptions) => invokeSingle(path, input, callOpts)
        if (prop === "$call") return (input?: unknown): RpcBatchDescriptor => ({ _tag: "RpcBatchDescriptor", path, input })
        return makeProxy([...segments, String(prop)])
      }
    })
  }
  return makeProxy([]) as RpcClient<TRouter>
}
