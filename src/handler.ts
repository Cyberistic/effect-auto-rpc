import { Cause, Context, Effect, Exit, Layer, ManagedRuntime, Option, Predicate as P, Schema, type Scope } from "effect"
import { HttpServerRequest, HttpServerResponse } from "effect/http"
import { InvalidEnvelopeError, PayloadTooLargeError, parseJsonRequest, parseMultipartRequest, parseWireEnvelope, serializeEnvelope, type WireEnvelope } from "./envelope.ts"
import { generateOpenApiDocument, type OpenApiDocument, type OpenApiOptions } from "./openapi.ts"
import { EntityPoolCollector, InvalidInputError, RpcRequest, flattenRouter, resolveErrorHttpStatus, type AnyProcedure, type EntityRecord, type InferRouterServices, type Router } from "./procedure.ts"

export interface BatchCallResultSuccess { readonly id: string; readonly ok: true; readonly data?: WireEnvelope | undefined; readonly notModified?: boolean | undefined; readonly etag?: string | undefined }
export interface BatchCallResultFailure { readonly id: string; readonly ok: false; readonly status: number; readonly error: Readonly<Record<string, unknown>> }
export type BatchCallResult = BatchCallResultSuccess | BatchCallResultFailure
export interface ColumnarEntityTableWire {
  readonly table: string
  readonly pks: ReadonlyArray<string | number>
  readonly cols: ReadonlyArray<string>
  readonly rows: ReadonlyArray<ReadonlyArray<unknown>>
  readonly deletes?: ReadonlyArray<string | number> | undefined
}
export interface BatchResponsePayload {
  readonly results: ReadonlyArray<BatchCallResult>
  readonly entities?: ReadonlyArray<EntityRecord> | undefined
  readonly entitiesCols?: ReadonlyArray<ColumnarEntityTableWire> | undefined
  readonly entitiesMeta?: WireEnvelope["meta"] | undefined
}

/** Fast deterministic 64-bit content fingerprint (dual 32-bit FNV-1a + length) for per-atom conditional `/__batch` revalidation. */
const computeEnvelopeEtag = (env: WireEnvelope): string => {
  const s = JSON.stringify(env)
  let h1 = 0x811c9dc5
  let h2 = 0x9e3779b9
  for (let i = 0; i < s.length; i += 1) {
    const c = s.charCodeAt(i)
    h1 = Math.imul(h1 ^ c, 0x01000193)
    h2 = Math.imul(h2 ^ (c + i), 0x85ebca6b)
  }
  return `${s.length.toString(36)}:${(h1 >>> 0).toString(36)}:${(h2 >>> 0).toString(36)}`
}

export interface RpcHttpMiddlewareContext {
  readonly path: string
  readonly isBatch: boolean
  readonly procedure: AnyProcedure | undefined
  readonly annotations: Context.Context<never>
}

/** HTTP-response-level middleware (e.g. Idempotency-Key response caching, version floor checks, CORS, audit logging). */
export type RpcHttpMiddleware<R = never> = (
  next: Effect.Effect<HttpServerResponse.HttpServerResponse, never, HttpServerRequest.HttpServerRequest | R | Scope.Scope>,
  ctx: RpcHttpMiddlewareContext
) => Effect.Effect<HttpServerResponse.HttpServerResponse, never, HttpServerRequest.HttpServerRequest | R | Scope.Scope>

export interface RpcHandlerOptions<R = never> {
  readonly prefix?: string | undefined
  readonly runtimeLayer?: Layer.Layer<R, any, never> | undefined
  readonly runtime?: ManagedRuntime.ManagedRuntime<R, any> | undefined
  readonly maxUploadBytes?: number | undefined
  readonly openapi?: OpenApiOptions | false | undefined
  readonly httpMiddleware?: RpcHttpMiddleware<R> | ReadonlyArray<RpcHttpMiddleware<R>> | undefined
  /** Sideband entity-pool wire encoding: `"rows"` (default) or `"columnar"` (2x-4x smaller JSON, zero repeated keys). */
  readonly entitiesFormat?: "rows" | "columnar" | undefined
  readonly onDefect?: ((cause: Cause.Cause<unknown>, path: string) => void) | undefined
}

export interface RpcHandler {
  (request: Request): Promise<Response>
  readonly dispose: () => Promise<void>
  readonly openapi: () => OpenApiDocument
  readonly httpEffect: Effect.Effect<HttpServerResponse.HttpServerResponse, never, HttpServerRequest.HttpServerRequest | any>
}

const REDACTED = { _tag: "InternalServerError", code: "INTERNAL_SERVER_ERROR", status: 500, message: "Internal server error" } as const

const jsonRes = (body: unknown, status = 200): HttpServerResponse.HttpServerResponse =>
  HttpServerResponse.jsonUnsafe(body, { status })

const UNDEF_COL_SENTINEL = "\u0000__u__"

const packEntitiesColumnar = (entities: ReadonlyArray<EntityRecord>): ReadonlyArray<ColumnarEntityTableWire> => {
  const byTable = new Map<string, { readonly upserts: Array<EntityRecord>; readonly deletes: Array<string | number> }>()
  for (const e of entities) {
    let entry = byTable.get(e.table)
    if (entry === undefined) { entry = { upserts: [], deletes: [] }; byTable.set(e.table, entry) }
    if (e.op === "delete") entry.deletes.push(e.pk)
    else entry.upserts.push(e)
  }
  const out: Array<ColumnarEntityTableWire> = []
  for (const [table, entry] of byTable.entries()) {
    const colSet = new Set<string>()
    for (const u of entry.upserts) for (const k of Object.keys(u.record)) colSet.add(k)
    const cols = Array.from(colSet)
    out.push({
      table,
      pks: entry.upserts.map((u) => u.pk),
      cols,
      rows: entry.upserts.map((u) => cols.map((c) => (c in u.record ? u.record[c] : UNDEF_COL_SENTINEL))),
      ...(entry.deletes.length > 0 ? { deletes: entry.deletes } : {})
    })
  }
  return out
}

const encodeEntities = (
  entities: ReadonlyArray<EntityRecord>,
  format: "rows" | "columnar" = "rows"
): {
  readonly entities?: ReadonlyArray<EntityRecord>
  readonly entitiesCols?: ReadonlyArray<ColumnarEntityTableWire>
  readonly entitiesMeta?: WireEnvelope["meta"]
} => {
  if (format === "columnar") {
    const env = serializeEnvelope(packEntitiesColumnar(entities))
    return env.meta !== undefined && env.meta.length > 0
      ? { entitiesCols: env.json as ReadonlyArray<ColumnarEntityTableWire>, entitiesMeta: env.meta }
      : { entitiesCols: env.json as ReadonlyArray<ColumnarEntityTableWire> }
  }
  const env = serializeEnvelope(entities)
  return env.meta !== undefined && env.meta.length > 0
    ? { entities: env.json as ReadonlyArray<EntityRecord>, entitiesMeta: env.meta }
    : { entities: env.json as ReadonlyArray<EntityRecord> }
}

const extractErrorPayload = (error: Record<string, unknown>, status: number): Record<string, unknown> => {
  const out: Record<string, unknown> = {}
  for (const key of Object.keys(error)) {
    if (key === "stack" || key === "cause") continue
    const v = error[key]
    out[key] = typeof v === "bigint" ? v.toString() : v
  }
  if (!("_tag" in out) && P.isString(error._tag)) out._tag = error._tag
  if (!("code" in out) && P.isString(out._tag)) out.code = out._tag
  if (!("status" in out)) out.status = status
  if (!("message" in out) && P.isString(error.message)) out.message = error.message
  return out
}

const errorInstanceStatus = (err: Record<string, unknown>): number | undefined => {
  if (P.isNumber(err.status)) return err.status
  const ctor = err.constructor as { httpStatus?: unknown; ast?: unknown } | undefined
  if (ctor && P.isNumber(ctor.httpStatus)) return ctor.httpStatus
  if (ctor && Schema.isSchema(ctor)) return resolveErrorHttpStatus(ctor as unknown as Schema.Top, 400)
  return undefined
}

export const mapRpcFailure = (
  cause: Cause.Cause<unknown>,
  procedure: AnyProcedure | undefined,
  path: string,
  onDefect?: (cause: Cause.Cause<unknown>, path: string) => void
): { readonly status: number; readonly body: Readonly<Record<string, unknown>> } => {
  const errOpt = Cause.hasDies(cause) ? Option.none() : Cause.findErrorOption(cause)
  if (Option.isSome(errOpt)) {
    const err = errOpt.value
    if (err instanceof InvalidInputError || err instanceof InvalidEnvelopeError || err instanceof PayloadTooLargeError) {
      const status = (err.constructor as { httpStatus?: number }).httpStatus ?? 400
      return { status, body: extractErrorPayload(err as unknown as Record<string, unknown>, status) }
    }
    if (P.isObject(err) && P.isString((err as { _tag?: unknown })._tag)) {
      const rec = err as Record<string, unknown>
      const tag = rec._tag as string
      const reg = procedure?.errors.get(tag)
      if (reg !== undefined) return { status: reg.status, body: extractErrorPayload(rec, reg.status) }
      if (procedure === undefined || procedure.errors.size === 0) {
        const status = errorInstanceStatus(rec) ?? 400
        return { status, body: extractErrorPayload(rec, status) }
      }
    }
  }
  onDefect?.(cause, path)
  return { status: 500, body: REDACTED }
}

export const runProcedure = (proc: AnyProcedure, rawInput: unknown, path = "anonymous"): Effect.Effect<unknown, unknown, any> =>
  Effect.gen(function* () {
    const decoded = Option.isSome(proc.inputSchema)
      ? yield* Schema.decodeUnknownEffect(proc.inputSchema.value)(rawInput).pipe(Effect.mapError((e) => new InvalidInputError({ message: e.message })))
      : rawInput
    return yield* proc.execute(decoded, path)
  })

const decodeBatchRequest = Schema.decodeUnknownEffect(
  Schema.Struct({
    viewerId: Schema.optional(Schema.String),
    calls: Schema.Array(
      Schema.Struct({
        id: Schema.String,
        path: Schema.String,
        input: Schema.optional(Schema.Unknown),
        etag: Schema.optional(Schema.String)
      })
    )
  })
)

const extractWebRequest = (req: HttpServerRequest.HttpServerRequest): Request => {
  if (typeof Request !== "undefined" && req.source instanceof Request) return req.source
  const headers = new Headers()
  for (const [k, v] of Object.entries(req.headers)) headers.set(k, String(v))
  const url = req.url.startsWith("http://") || req.url.startsWith("https://") ? req.url : `http://localhost${req.url}`
  return new Request(url, { method: req.method, headers })
}

/** Build an Effect v4 `HttpServerResponse` Effect (`HttpEffect`-compatible) for any `effect-auto-rpc` router. */
export function createRpcHttpEffect<TRouter extends Router, R = InferRouterServices<TRouter>>(
  appRouter: TRouter,
  options: Omit<RpcHandlerOptions<R>, "runtimeLayer" | "runtime"> = {}
): {
  readonly httpEffect: Effect.Effect<HttpServerResponse.HttpServerResponse, never, HttpServerRequest.HttpServerRequest | R | Scope.Scope>
  readonly openapi: () => OpenApiDocument
} {
  const rawPrefix = (options.prefix ?? "/rpc").replace(/\/+$/, "")
  const prefix = rawPrefix.startsWith("/") ? rawPrefix : `/${rawPrefix}`
  const maxUploadBytes = options.maxUploadBytes ?? 10 * 1024 * 1024
  const entitiesFormat = options.entitiesFormat ?? "rows"
  const procedures = flattenRouter(appRouter)
  const httpMiddlewares: ReadonlyArray<RpcHttpMiddleware<R>> = options.httpMiddleware === undefined
    ? []
    : Array.isArray(options.httpMiddleware) ? options.httpMiddleware : [options.httpMiddleware]

  let cachedOpenApi: OpenApiDocument | undefined
  const getOpenApi = (): OpenApiDocument =>
    (cachedOpenApi ??= generateOpenApiDocument(appRouter, { prefix, ...(options.openapi === false ? {} : (options.openapi ?? {})) }))

  const wrapHttp = (
    eff: Effect.Effect<HttpServerResponse.HttpServerResponse, never, HttpServerRequest.HttpServerRequest | R | Scope.Scope>,
    ctx: RpcHttpMiddlewareContext
  ): Effect.Effect<HttpServerResponse.HttpServerResponse, never, HttpServerRequest.HttpServerRequest | R | Scope.Scope> => {
    let out = eff
    for (let i = httpMiddlewares.length - 1; i >= 0; i--) out = httpMiddlewares[i]!(out, ctx)
    return out
  }

  const handleBatchEffect = (
    httpReq: HttpServerRequest.HttpServerRequest,
    webReq: Request
  ): Effect.Effect<HttpServerResponse.HttpServerResponse, never, HttpServerRequest.HttpServerRequest | R | Scope.Scope> =>
    Effect.gen(function* () {
      const exit = yield* Effect.exit(
        Effect.gen(function* () {
          const text = yield* Effect.tryPromise({ try: () => webReq.text(), catch: (c) => new InvalidEnvelopeError({ message: `Failed to read batch body: ${String(c)}` }) })
          const raw = yield* Effect.try({ try: () => JSON.parse(text) as unknown, catch: (c) => new InvalidEnvelopeError({ message: `Invalid batch JSON: ${String(c)}` }) })
          const batch = yield* decodeBatchRequest(raw).pipe(Effect.mapError((e) => new InvalidInputError({ message: e.message })))
          const collector = yield* EntityPoolCollector.make
          const viewerId = Option.fromNullishOr(batch.viewerId)

          const results = yield* Effect.forEach(
            batch.calls,
            (call) =>
              Effect.gen(function* () {
                const proc = procedures.get(call.path)
                if (proc === undefined) {
                  return { id: call.id, ok: false, status: 404, error: { _tag: "NotFoundError", code: "NOT_FOUND", status: 404, message: `Procedure '${call.path}' not found` } } satisfies BatchCallResultFailure
                }
                const callExit = yield* Effect.exit(
                  Effect.gen(function* () {
                    return yield* runProcedure(proc, call.input === undefined ? undefined : yield* parseWireEnvelope(call.input), call.path)
                  }).pipe(
                    Effect.provideService(RpcRequest, { request: webReq, headers: webReq.headers, path: call.path, viewerId, annotations: proc.annotations }),
                    Effect.provideService(EntityPoolCollector, collector),
                    Effect.provideService(HttpServerRequest.HttpServerRequest, httpReq)
                  )
                )
                if (Exit.isSuccess(callExit)) {
                  const env = serializeEnvelope(callExit.value)
                  const etag = computeEnvelopeEtag(env)
                  if (call.etag !== undefined && call.etag === etag) {
                    return { id: call.id, ok: true, notModified: true, etag } satisfies BatchCallResultSuccess
                  }
                  return { id: call.id, ok: true, data: env, etag } satisfies BatchCallResultSuccess
                }
                const mapped = mapRpcFailure(callExit.cause, proc, call.path, options.onDefect)
                return { id: call.id, ok: false, status: mapped.status, error: mapped.body } satisfies BatchCallResultFailure
              }),
            { concurrency: "unbounded" }
          )
          return { results, ...encodeEntities(yield* collector.drain, entitiesFormat) } satisfies BatchResponsePayload
        }).pipe(Effect.withSpan("rpc.__batch")) as Effect.Effect<BatchResponsePayload, any, HttpServerRequest.HttpServerRequest | R | Scope.Scope>
      )
      if (Exit.isSuccess(exit)) return jsonRes(exit.value, 200)
      const mapped = mapRpcFailure(exit.cause, undefined, "__batch", options.onDefect)
      return jsonRes(mapped.body, mapped.status)
    })

  const handleSingleEffect = (
    httpReq: HttpServerRequest.HttpServerRequest,
    webReq: Request,
    procPath: string,
    proc: AnyProcedure
  ): Effect.Effect<HttpServerResponse.HttpServerResponse, never, HttpServerRequest.HttpServerRequest | R | Scope.Scope> =>
    Effect.gen(function* () {
      const isMultipart = (webReq.headers.get("content-type") ?? "").toLowerCase().includes("multipart/form-data")
      const exit = yield* Effect.exit(
        Effect.gen(function* () {
          const rawInput = isMultipart ? yield* parseMultipartRequest(webReq, maxUploadBytes) : yield* parseJsonRequest(webReq)
          const collector = yield* EntityPoolCollector.make
          const output = yield* runProcedure(proc, rawInput, procPath).pipe(
            Effect.provideService(RpcRequest, { request: webReq, headers: webReq.headers, path: procPath, viewerId: Option.fromNullishOr(webReq.headers.get("x-viewer-id")), annotations: proc.annotations }),
            Effect.provideService(EntityPoolCollector, collector),
            Effect.provideService(HttpServerRequest.HttpServerRequest, httpReq)
          )
          return { output, entities: yield* collector.drain }
        })
      )
      if (Exit.isSuccess(exit)) {
        const env = serializeEnvelope(exit.value.output)
        return jsonRes(exit.value.entities.length > 0 ? { ...env, ...encodeEntities(exit.value.entities, entitiesFormat) } : env, 200)
      }
      const mapped = mapRpcFailure(exit.cause, proc, procPath, options.onDefect)
      return jsonRes(mapped.body, mapped.status)
    })

  const httpEffect: Effect.Effect<HttpServerResponse.HttpServerResponse, never, HttpServerRequest.HttpServerRequest | R | Scope.Scope> =
    Effect.gen(function* () {
      const httpReq = yield* HttpServerRequest.HttpServerRequest
      const webReq = extractWebRequest(httpReq)
      const pathname = new URL(webReq.url).pathname
      if (httpReq.method === "GET" && options.openapi !== false && (pathname === "/openapi.json" || pathname === `${prefix}/openapi.json`)) {
        return jsonRes(getOpenApi(), 200)
      }
      if (!pathname.startsWith(`${prefix}/`)) {
        return jsonRes({ _tag: "NotFoundError", code: "NOT_FOUND", status: 404, message: "Route not found" }, 404)
      }
      if (httpReq.method !== "POST") {
        return jsonRes({ _tag: "MethodNotAllowedError", code: "METHOD_NOT_ALLOWED", status: 405, message: "RPC endpoints require POST" }, 405)
      }
      const procPath = pathname.slice(prefix.length + 1)
      if (procPath === "__batch") {
        return yield* wrapHttp(handleBatchEffect(httpReq, webReq), { path: "__batch", isBatch: true, procedure: undefined, annotations: Context.empty() })
      }
      const proc = procedures.get(procPath)
      if (proc === undefined) {
        return jsonRes({ _tag: "NotFoundError", code: "NOT_FOUND", status: 404, message: `Procedure '${procPath}' not found` }, 404)
      }
      return yield* wrapHttp(handleSingleEffect(httpReq, webReq, procPath, proc), { path: procPath, isBatch: false, procedure: proc, annotations: proc.annotations })
    })

  return { httpEffect, openapi: getOpenApi }
}

/** Create a Web-Standard Fetch handler executing each HTTP request (and `/__batch`) inside ONE Effect fiber with native `HttpServerRequest` & abort→interruption. */
export function createRpcHandler<TRouter extends Router, R = InferRouterServices<TRouter>>(
  appRouter: TRouter,
  options: [InferRouterServices<TRouter>] extends [never]
    ? RpcHandlerOptions<R> | undefined
    : RpcHandlerOptions<R> & ([InferRouterServices<TRouter>] extends [R] ? {} : { readonly __missingServices: Exclude<InferRouterServices<TRouter>, R> }) = undefined as never
): RpcHandler {
  const opts: RpcHandlerOptions<R> = options ?? {}
  const ownsRuntime = opts.runtime === undefined && opts.runtimeLayer !== undefined
  const runtime = opts.runtime ?? (opts.runtimeLayer !== undefined ? ManagedRuntime.make(opts.runtimeLayer) : undefined)
  const { httpEffect, openapi } = createRpcHttpEffect<TRouter, R>(appRouter, opts)

  const fetchHandler = async (request: Request): Promise<Response> => {
    const httpReq = HttpServerRequest.fromWeb(request)
    const program = Effect.scoped(httpEffect).pipe(Effect.provideService(HttpServerRequest.HttpServerRequest, httpReq))
    const response = runtime !== undefined
      ? await runtime.runPromise(program as Effect.Effect<HttpServerResponse.HttpServerResponse, never, R>, { signal: request.signal })
      : await Effect.runPromise(program as Effect.Effect<HttpServerResponse.HttpServerResponse, never, never>, { signal: request.signal })
    return HttpServerResponse.toWeb(response)
  }

  return Object.assign(fetchHandler, {
    dispose: async () => { if (ownsRuntime && runtime !== undefined) await runtime.dispose() },
    openapi,
    httpEffect
  })
}
