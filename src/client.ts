import { Effect, Predicate as P, Schema } from "effect"
import { HttpClient, HttpClientRequest } from "effect/http"
import { containsFile, deserializeEnvelope, encodeMultipartBody, serializeEnvelope, type WireEnvelope } from "./envelope.ts"
import type { BatchResponsePayload, ColumnarEntityTableWire } from "./handler.ts"
import type { AnyProcedure, EntityRecord, InferProcedureError, InferProcedureInput, InferProcedureOutput, Router } from "./procedure.ts"

/** Client-side transport/unknown RPC failure carrying HTTP status, remote `_tag`, and structured error data. */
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

export interface RpcAutoBatchOptions {
  /** Microtask/timer coalescing window in milliseconds (default `0`: coalesce within current tick). */
  readonly windowMs?: number | undefined
  /** Maximum number of calls per `/__batch` request (default `50`). */
  readonly maxBatchSize?: number | undefined
  /**
   * Per-atom conditional revalidation (`ifNoneMatch` / `notModified`): caches per-call
   * content ETags and sends them inside `/__batch`; unchanged atoms return ~55 bytes
   * (`notModified: true`) and preserve exact JS object identity (0 React re-renders!).
   */
  readonly conditionalRevalidate?: boolean | undefined
  /** Maximum cached ETag entries when `conditionalRevalidate` is enabled (default `256`). */
  readonly maxEtagEntries?: number | undefined
}

export interface RpcClientOptions {
  readonly url: string
  readonly fetch?: ((input: RequestInfo | URL, init?: RequestInit) => Promise<Response>) | undefined
  readonly headers?: HeadersInit | (() => HeadersInit | Promise<HeadersInit>) | undefined
  readonly onEntities?: ((entities: ReadonlyArray<EntityRecord>) => void | Promise<void>) | undefined
  readonly viewerId?: string | (() => string | undefined) | undefined
  /** Optional microtask/window auto-batching coalescing concurrent non-file calls into one `POST /__batch`. */
  readonly batch?: boolean | RpcAutoBatchOptions | undefined
}

export interface RpcBatchDescriptor<Output = unknown> {
  readonly _tag: "RpcBatchDescriptor"
  readonly path: string
  readonly input: unknown
  readonly _output?: Output
}
export interface RawBatchCall { readonly id: string; readonly path: string; readonly input?: unknown; readonly etag?: string | undefined }
export type RpcBatchResults<T extends Record<string, RpcBatchDescriptor<any>>> = { readonly [K in keyof T]: T[K] extends RpcBatchDescriptor<infer O> ? O : unknown }
export interface RpcBatchOutcome<T> { readonly results: T; readonly entities: ReadonlyArray<EntityRecord> }

type IsOptionalInput<Input> = 0 extends 1 & Input ? false : [undefined] extends [Input] ? true : [Input] extends [void | undefined] ? true : false
type OptionalCall<Input, Return> = IsOptionalInput<Input> extends true ? (input?: Input, options?: RpcCallOptions) => Return : (input: Input, options?: RpcCallOptions) => Return
type OptionalDescriptor<Input, Output> = IsOptionalInput<Input> extends true ? (input?: Input) => RpcBatchDescriptor<Output> : (input: Input) => RpcBatchDescriptor<Output>

/** Procedure client preserving the server's exact tagged error union `Errors` alongside `RpcClientError` for E2E `Effect.catchTag(...)`. */
export type RpcProcedureClient<Input, Output, Errors = never, Req = never> = OptionalCall<Input, Promise<Output>> & {
  readonly effect: OptionalCall<Input, Effect.Effect<Output, Errors | RpcClientError, Req>>
  readonly $call: OptionalDescriptor<Input, Output>
}
export type RpcRouterClient<R extends Router, Req = never> = {
  readonly [K in keyof R]: R[K] extends AnyProcedure
    ? RpcProcedureClient<InferProcedureInput<R[K]>, InferProcedureOutput<R[K]>, InferProcedureError<R[K]>, Req>
    : R[K] extends Router ? RpcRouterClient<R[K], Req> : never
}
export type RpcClient<R extends Router, Req = never> = RpcRouterClient<R, Req> & {
  readonly $batch: {
    <const T extends Record<string, RpcBatchDescriptor<any>>>(calls: T, options?: RpcCallOptions): Promise<RpcBatchOutcome<RpcBatchResults<T>>>
    (calls: ReadonlyArray<RawBatchCall>, options?: RpcCallOptions): Promise<RpcBatchOutcome<Readonly<Record<string, unknown>>>>
  }
  readonly $batchEffect: {
    <const T extends Record<string, RpcBatchDescriptor<any>>>(calls: T, options?: RpcCallOptions): Effect.Effect<RpcBatchOutcome<RpcBatchResults<T>>, RpcClientError, Req>
    (calls: ReadonlyArray<RawBatchCall>, options?: RpcCallOptions): Effect.Effect<RpcBatchOutcome<Readonly<Record<string, unknown>>>, RpcClientError, Req>
  }
}

const mergeHeaders = async (base: RpcClientOptions["headers"], override?: HeadersInit): Promise<Headers> => {
  const headers = new Headers(typeof base === "function" ? await base() : base)
  if (override !== undefined) new Headers(override).forEach((v, k) => headers.set(k, v))
  return headers
}

const FRAMEWORK_ERROR_TAGS = new Set([
  "InternalServerError",
  "NotFoundError",
  "MethodNotAllowedError",
  "InvalidInputError",
  "InvalidEnvelopeError",
  "PayloadTooLargeError"
])

/** Revive remote domain tagged errors so `Effect.catchTag("NotFoundError", ...)` works E2E on the client! */
const reviveRemoteError = (status: number, path: string, payload: unknown): unknown => {
  const rec = P.isObject(payload) ? (payload as Record<string, unknown>) : undefined
  const remoteTag = rec && P.isString(rec._tag) ? rec._tag : undefined
  if (remoteTag !== undefined && !FRAMEWORK_ERROR_TAGS.has(remoteTag)) {
    return Object.assign(new Error(P.isString(rec?.message) ? rec.message : `RPC call '${path}' failed (${remoteTag})`), rec, {
      _tag: remoteTag,
      status
    })
  }
  const code = rec && P.isString(rec.code) ? rec.code : (remoteTag ?? `HTTP_${status}`)
  const message = rec && P.isString(rec.message) ? rec.message : `RPC call '${path}' failed (${code})`
  return new RpcClientError({ status, code, ...(remoteTag !== undefined ? { remoteTag } : {}), message, data: payload, path })
}

const parseResponseJson = async (res: Response): Promise<unknown> => {
  const text = await res.text()
  if (text.trim().length === 0) return undefined
  try { return JSON.parse(text) as unknown } catch { return text }
}

const isTaggedError = (value: unknown): boolean => P.isObject(value) && P.isString((value as { _tag?: unknown })._tag)

const wrapNetworkError = (path: string) => (cause: unknown): unknown =>
  cause instanceof RpcClientError || isTaggedError(cause)
    ? cause
    : new RpcClientError({ status: 0, code: "NETWORK_ERROR", message: cause instanceof Error ? cause.message : String(cause), data: cause, path })

const UNDEF_COL_SENTINEL = "\u0000__u__"

const unpackEntitiesColumnar = (tables: ReadonlyArray<ColumnarEntityTableWire>): ReadonlyArray<EntityRecord> => {
  const out: Array<EntityRecord> = []
  for (const tbl of tables) {
    for (let i = 0; i < tbl.pks.length; i += 1) {
      const row = tbl.rows[i]!
      const record: Record<string, unknown> = {}
      for (let c = 0; c < tbl.cols.length; c += 1) {
        const v = row[c]
        if (v !== UNDEF_COL_SENTINEL) record[tbl.cols[c]!] = v
      }
      out.push({ table: tbl.table, pk: tbl.pks[i]!, record })
    }
    for (const delPk of tbl.deletes ?? []) out.push({ table: tbl.table, pk: delPk, op: "delete", record: {} })
  }
  return out
}

const decodeEntities = (rawRows: unknown, meta: unknown, rawCols?: unknown): ReadonlyArray<EntityRecord> => {
  if (Array.isArray(rawCols)) {
    const decoded = (Array.isArray(meta) && meta.length > 0 ? deserializeEnvelope({ json: rawCols, meta: meta as WireEnvelope["meta"] }) : rawCols) as ReadonlyArray<ColumnarEntityTableWire>
    return unpackEntitiesColumnar(decoded)
  }
  return Array.isArray(rawRows)
    ? (Array.isArray(meta) && meta.length > 0 ? deserializeEnvelope({ json: rawRows, meta: meta as WireEnvelope["meta"] }) : rawRows) as ReadonlyArray<EntityRecord>
    : []
}

const headerKey = (headers: Headers): string =>
  Array.from(headers.entries()).sort(([a], [b]) => a.localeCompare(b)).map(([k, v]) => `${k}:${v}`).join("\n")

interface PendingAutoBatchItem {
  readonly id: string
  readonly path: string
  readonly input: unknown
  readonly resolve: (value: unknown) => void
  readonly reject: (err: unknown) => void
  readonly cleanup: () => void
  aborted: boolean
  onSliceAbort?: () => void
}

const toAbortError = (signal: AbortSignal): unknown =>
  signal.reason !== undefined ? signal.reason : new DOMException("The operation was aborted.", "AbortError")

/** Create a zero-overhead typed Effect + Promise RPC client (with E2E tagged error revival and optional auto-batching). */
export const createRpcClient = <TRouter extends Router>(options: RpcClientOptions): RpcClient<TRouter> => {
  const baseUrl = options.url.replace(/\/+$/, "")
  const fetchImpl = options.fetch ?? globalThis.fetch
  const getViewer = (override?: string) => override ?? (typeof options.viewerId === "function" ? options.viewerId() : options.viewerId)
  const batchCfg: RpcAutoBatchOptions | undefined = options.batch === true ? {} : options.batch === false ? undefined : options.batch

  let seq = 0
  const pendingBuckets = new Map<string, { readonly headers: Headers; readonly viewerId: string | undefined; readonly items: Array<PendingAutoBatchItem>; scheduled: boolean }>()
  const conditionalRevalidate = batchCfg?.conditionalRevalidate ?? false
  const maxEtagEntries = Math.max(16, batchCfg?.maxEtagEntries ?? 256)
  const etagCache = new Map<string, { readonly etag: string; readonly value: unknown }>()

  const etagKeyOf = (viewerId: string | undefined, canonicalHeaders: string, path: string, input: unknown): string => {
    let serialized = ""
    try { serialized = input === undefined ? "" : JSON.stringify(serializeEnvelope(input)) } catch { serialized = String(input) }
    return `${viewerId ?? ""}\n${canonicalHeaders}\n${path}\n${serialized}`
  }

  const rememberEtag = (key: string, etag: string, value: unknown): void => {
    if (etagCache.has(key)) etagCache.delete(key)
    else if (etagCache.size >= maxEtagEntries) {
      const oldest = etagCache.keys().next().value
      if (oldest !== undefined) etagCache.delete(oldest)
    }
    etagCache.set(key, { etag, value })
  }

  const invokeBatchRaw = async (
    rawCalls: ReadonlyArray<RawBatchCall>,
    headers: Headers,
    viewerId: string | undefined,
    signal?: AbortSignal
  ): Promise<{ readonly results: ReadonlyMap<string, { readonly ok: true; readonly value: unknown } | { readonly ok: false; readonly error: unknown }>; readonly entities: ReadonlyArray<EntityRecord> }> => {
    if (!headers.has("content-type")) headers.set("content-type", "application/json")
    const canonicalHeaders = conditionalRevalidate ? headerKey(headers) : ""
    const cacheKeysById = new Map<string, string>()
    const wireCalls = rawCalls.map((c) => {
      let etag = c.etag
      if (conditionalRevalidate) {
        const ck = etagKeyOf(viewerId, canonicalHeaders, c.path, c.input)
        cacheKeysById.set(c.id, ck)
        if (etag === undefined) etag = etagCache.get(ck)?.etag
      }
      return {
        id: c.id,
        path: c.path,
        ...(c.input !== undefined ? { input: serializeEnvelope(c.input) } : {}),
        ...(etag !== undefined ? { etag } : {})
      }
    })
    const res = await fetchImpl(`${baseUrl}/__batch`, {
      method: "POST",
      headers,
      body: JSON.stringify({
        ...(viewerId !== undefined ? { viewerId } : {}),
        calls: wireCalls
      }),
      ...(signal !== undefined ? { signal } : {})
    })
    const payload = await parseResponseJson(res)
    if (!res.ok) throw reviveRemoteError(res.status, "__batch", payload)
    const batch = payload as BatchResponsePayload
    const entities = decodeEntities(batch.entities, batch.entitiesMeta, batch.entitiesCols)
    if (entities.length > 0 && options.onEntities) await options.onEntities(entities)
    const out = new Map<string, { readonly ok: true; readonly value: unknown } | { readonly ok: false; readonly error: unknown }>()
    for (const item of batch.results) {
      if (item.ok) {
        const ck = cacheKeysById.get(item.id)
        if (item.notModified === true && ck !== undefined) {
          const cached = etagCache.get(ck)
          if (cached !== undefined) {
            out.set(item.id, { ok: true, value: cached.value })
            continue
          }
        }
        const value = item.data !== undefined ? deserializeEnvelope(item.data) : undefined
        if (conditionalRevalidate && ck !== undefined && item.etag !== undefined) {
          rememberEtag(ck, item.etag, value)
        }
        out.set(item.id, { ok: true, value })
      } else {
        out.set(item.id, { ok: false, error: reviveRemoteError(item.status, item.id, item.error) })
      }
    }
    return { results: out, entities }
  }

  const flushBucket = (key: string): void => {
    const bucket = pendingBuckets.get(key)
    if (bucket === undefined) return
    pendingBuckets.delete(key)
    const liveItems = bucket.items.filter((item) => !item.aborted)
    if (liveItems.length === 0) return
    const maxBatch = Math.max(1, batchCfg?.maxBatchSize ?? 50)
    for (let i = 0; i < liveItems.length; i += maxBatch) {
      const slice = liveItems.slice(i, i + maxBatch)
      const sliceController = new AbortController()
      let remaining = slice.length
      for (const item of slice) {
        item.onSliceAbort = () => {
          remaining -= 1
          if (remaining <= 0) sliceController.abort()
        }
      }
      const calls: ReadonlyArray<RawBatchCall> = slice.map((item) => ({ id: item.id, path: item.path, ...(item.input !== undefined ? { input: item.input } : {}) }))
      invokeBatchRaw(calls, new Headers(bucket.headers), bucket.viewerId, sliceController.signal).then(
        ({ results }) => {
          for (const item of slice) {
            item.cleanup()
            if (item.aborted) continue
            const entry = results.get(item.id)
            if (entry === undefined) item.reject(new RpcClientError({ status: 500, code: "MISSING_BATCH_RESULT", message: `Missing batch result for ${item.path}`, data: null, path: item.path }))
            else if (entry.ok) item.resolve(entry.value)
            else item.reject(entry.error)
          }
        },
        (err) => {
          for (const item of slice) {
            item.cleanup()
            if (!item.aborted) item.reject(wrapNetworkError(item.path)(err))
          }
        }
      )
    }
  }

  const invokeSingle = (path: string, input: unknown, callOpts?: RpcCallOptions): Effect.Effect<any, any> =>
    Effect.tryPromise({
      try: async (signal) => {
        const headers = await mergeHeaders(options.headers, callOpts?.headers)
        const viewerId = getViewer(callOpts?.viewerId)
        if (viewerId !== undefined && !headers.has("x-viewer-id")) headers.set("x-viewer-id", viewerId)
        const isMulti = containsFile(input)
        const itemSignal = callOpts?.signal ?? signal

        if (batchCfg !== undefined && !isMulti) {
          if (itemSignal.aborted) throw toAbortError(itemSignal)
          const key = `${viewerId ?? ""}\n${headerKey(headers)}`
          let bucket = pendingBuckets.get(key)
          if (bucket === undefined) {
            bucket = { headers, viewerId, items: [], scheduled: false }
            pendingBuckets.set(key, bucket)
          }
          const promise = new Promise<unknown>((resolve, reject) => {
            const onAbort = () => {
              if (item.aborted) return
              item.aborted = true
              item.cleanup()
              reject(toAbortError(itemSignal))
              item.onSliceAbort?.()
            }
            const item: PendingAutoBatchItem = {
              id: `q_${++seq}`,
              path,
              input,
              resolve,
              reject,
              aborted: false,
              cleanup: () => itemSignal.removeEventListener("abort", onAbort)
            }
            itemSignal.addEventListener("abort", onAbort, { once: true })
            bucket!.items.push(item)
          })
          if (!bucket.scheduled) {
            bucket.scheduled = true
            const win = batchCfg.windowMs ?? 0
            if (win <= 0) queueMicrotask(() => flushBucket(key))
            else setTimeout(() => flushBucket(key), win)
          }
          return await promise
        }

        if (isMulti) headers.delete("content-type")
        else if (!headers.has("content-type")) headers.set("content-type", "application/json")

        const res = await fetchImpl(`${baseUrl}/${path}`, {
          method: "POST",
          headers,
          body: isMulti ? encodeMultipartBody(input) : JSON.stringify(serializeEnvelope(input)),
          signal: callOpts?.signal ?? signal
        })
        const payload = await parseResponseJson(res)
        if (!res.ok) throw reviveRemoteError(res.status, path, payload)
        if (P.isObject(payload)) {
          const rec = payload as Record<string, unknown>
          const entities = decodeEntities(rec.entities, rec.entitiesMeta, rec.entitiesCols)
          if (entities.length > 0 && options.onEntities) await options.onEntities(entities)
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
        const viewerId = getViewer(callOpts?.viewerId)
        const rawCalls: ReadonlyArray<RawBatchCall> = Array.isArray(callsInput)
          ? callsInput
          : Object.entries(callsInput).map(([id, d]) => ({ id, path: d.path, input: d.input }))
        const { results: map, entities } = await invokeBatchRaw(rawCalls, headers, viewerId, callOpts?.signal ?? signal)
        const results: Record<string, unknown> = {}
        for (const [id, entry] of map) {
          if (!entry.ok) throw entry.error
          results[id] = entry.value
        }
        return { results, entities }
      },
      catch: (c) => wrapNetworkError("__batch")(c) as RpcClientError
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

export interface EffectHttpRpcClientOptions {
  readonly url: string
  readonly headers?: HeadersInit | (() => HeadersInit | Promise<HeadersInit>) | undefined
  readonly onEntities?: ((entities: ReadonlyArray<EntityRecord>) => Effect.Effect<void> | void | Promise<void>) | undefined
  readonly viewerId?: string | (() => string | undefined) | undefined
}

/** Effect-native RPC client powered by Effect v4 `HttpClient.HttpClient` (supports `HttpClient.retryTransient`, `HttpClient.mapRequest`, `Schedule`, and `Effect.timeout` natively). */
export const createEffectHttpClient = <TRouter extends Router>(
  options: EffectHttpRpcClientOptions
): RpcRouterClient<TRouter, HttpClient.HttpClient> & {
  readonly $batchEffect: {
    <const T extends Record<string, RpcBatchDescriptor<any>>>(calls: T, options?: RpcCallOptions): Effect.Effect<RpcBatchOutcome<RpcBatchResults<T>>, RpcClientError, HttpClient.HttpClient>
    (calls: ReadonlyArray<RawBatchCall>, options?: RpcCallOptions): Effect.Effect<RpcBatchOutcome<Readonly<Record<string, unknown>>>, RpcClientError, HttpClient.HttpClient>
  }
} => {
  const baseUrl = options.url.replace(/\/+$/, "")
  const getViewer = (override?: string) => override ?? (typeof options.viewerId === "function" ? options.viewerId() : options.viewerId)

  const handleEntities = (entities: ReadonlyArray<EntityRecord>): Effect.Effect<void> => {
    if (entities.length === 0 || !options.onEntities) return Effect.void
    const res = options.onEntities(entities)
    if (Effect.isEffect(res)) return res
    return Effect.promise(() => Promise.resolve(res))
  }

  const invokeSingle = (path: string, input: unknown, callOpts?: RpcCallOptions): Effect.Effect<any, any, HttpClient.HttpClient> =>
    Effect.gen(function* () {
      const http = yield* HttpClient.HttpClient
      const headers = yield* Effect.promise(() => mergeHeaders(options.headers, callOpts?.headers))
      const viewerId = getViewer(callOpts?.viewerId)
      if (viewerId !== undefined && !headers.has("x-viewer-id")) headers.set("x-viewer-id", viewerId)
      const isMulti = containsFile(input)

      let req = HttpClientRequest.post(`${baseUrl}/${path}`)
      headers.forEach((v, k) => {
        if (!isMulti || k.toLowerCase() !== "content-type") req = HttpClientRequest.setHeader(req, k, v)
      })
      req = isMulti
        ? HttpClientRequest.bodyFormData(req, encodeMultipartBody(input))
        : HttpClientRequest.bodyText(req, JSON.stringify(serializeEnvelope(input)), "application/json")

      const res = yield* http.execute(req).pipe(Effect.mapError(wrapNetworkError(path)))
      const text = yield* res.text.pipe(Effect.mapError(wrapNetworkError(path)))
      let payload: unknown = undefined
      if (text.trim().length > 0) {
        try { payload = JSON.parse(text) as unknown } catch { payload = text }
      }
      if (res.status < 200 || res.status >= 300) return yield* Effect.fail(reviveRemoteError(res.status, path, payload))
      if (P.isObject(payload)) {
        const rec = payload as Record<string, unknown>
        yield* handleEntities(decodeEntities(rec.entities, rec.entitiesMeta, rec.entitiesCols))
        if ("json" in rec) return deserializeEnvelope(rec as unknown as WireEnvelope)
      }
      return payload
    })

  const invokeBatch = (
    callsInput: Record<string, RpcBatchDescriptor<any>> | ReadonlyArray<RawBatchCall>,
    callOpts?: RpcCallOptions
  ): Effect.Effect<RpcBatchOutcome<any>, RpcClientError, HttpClient.HttpClient> =>
    Effect.gen(function* () {
      const http = yield* HttpClient.HttpClient
      const headers = yield* Effect.promise(() => mergeHeaders(options.headers, callOpts?.headers))
      const viewerId = getViewer(callOpts?.viewerId)
      const rawCalls: ReadonlyArray<RawBatchCall> = Array.isArray(callsInput)
        ? callsInput
        : Object.entries(callsInput).map(([id, d]) => ({ id, path: d.path, input: d.input }))
      let req = HttpClientRequest.post(`${baseUrl}/__batch`)
      headers.forEach((v, k) => { req = HttpClientRequest.setHeader(req, k, v) })
      req = HttpClientRequest.bodyText(
        req,
        JSON.stringify({
          ...(viewerId !== undefined ? { viewerId } : {}),
          calls: rawCalls.map((c) => ({ id: c.id, path: c.path, ...(c.input !== undefined ? { input: serializeEnvelope(c.input) } : {}) }))
        }),
        "application/json"
      )
      const res = yield* http.execute(req).pipe(Effect.mapError((c) => wrapNetworkError("__batch")(c) as RpcClientError))
      const text = yield* res.text.pipe(Effect.mapError((c) => wrapNetworkError("__batch")(c) as RpcClientError))
      const payload = text.trim().length > 0 ? (JSON.parse(text) as unknown) : undefined
      if (res.status < 200 || res.status >= 300) return yield* Effect.fail(reviveRemoteError(res.status, "__batch", payload) as RpcClientError)
      const batch = payload as BatchResponsePayload
      const entities = decodeEntities(batch.entities, batch.entitiesMeta, batch.entitiesCols)
      yield* handleEntities(entities)
      const results: Record<string, unknown> = {}
      for (const item of batch.results) {
        if (!item.ok) return yield* Effect.fail(reviveRemoteError(item.status, item.id, item.error) as RpcClientError)
        results[item.id] = item.data !== undefined ? deserializeEnvelope(item.data) : undefined
      }
      return { results, entities } satisfies RpcBatchOutcome<any>
    })

  const makeProxy = (segments: ReadonlyArray<string>): unknown => {
    const path = segments.join("/")
    return new Proxy(() => {}, {
      get(_target, prop) {
        if (prop === "then" || prop === "catch" || prop === "finally" || typeof prop === "symbol") return undefined
        if (segments.length === 0 && prop === "$batchEffect") return invokeBatch
        if (prop === "effect") return (input?: unknown, callOpts?: RpcCallOptions) => invokeSingle(path, input, callOpts)
        if (prop === "$call") return (input?: unknown): RpcBatchDescriptor => ({ _tag: "RpcBatchDescriptor", path, input })
        return makeProxy([...segments, String(prop)])
      }
    })
  }
  return makeProxy([]) as any
}
