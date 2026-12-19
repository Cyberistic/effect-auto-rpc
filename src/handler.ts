import { Cause, Effect, Exit, Layer, ManagedRuntime, Option, Predicate as P, Schema } from "effect"
import { InvalidEnvelopeError, PayloadTooLargeError, parseJsonRequest, parseMultipartRequest, parseWireEnvelope, serializeEnvelope, type WireEnvelope } from "./envelope.ts"
import { generateOpenApiDocument, type OpenApiDocument, type OpenApiOptions } from "./openapi.ts"
import { EntityPoolCollector, InvalidInputError, RpcRequest, flattenRouter, type AnyProcedure, type EntityRecord, type InferRouterServices, type Router } from "./procedure.ts"

export interface BatchCallResultSuccess { readonly id: string; readonly ok: true; readonly data: WireEnvelope }
export interface BatchCallResultFailure { readonly id: string; readonly ok: false; readonly status: number; readonly error: Readonly<Record<string, unknown>> }
export type BatchCallResult = BatchCallResultSuccess | BatchCallResultFailure
export interface BatchResponsePayload { readonly results: ReadonlyArray<BatchCallResult>; readonly entities: ReadonlyArray<EntityRecord>; readonly entitiesMeta?: WireEnvelope["meta"] | undefined }

export interface RpcHandlerOptions<R = never> {
  readonly prefix?: string | undefined
  readonly runtimeLayer?: Layer.Layer<R, any, never> | undefined
  readonly runtime?: ManagedRuntime.ManagedRuntime<R, any> | undefined
  readonly maxUploadBytes?: number | undefined
  readonly openapi?: OpenApiOptions | false | undefined
  readonly onDefect?: ((cause: Cause.Cause<unknown>, path: string) => void) | undefined
}

export interface RpcHandler {
  (request: Request): Promise<Response>
  readonly dispose: () => Promise<void>
  readonly openapi: () => OpenApiDocument
}

const REDACTED = { code: "INTERNAL_SERVER_ERROR", message: "Internal server error" } as const
const jsonResponse = (body: unknown, status = 200): Response =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json; charset=utf-8" } })
const encodeEntities = (entities: ReadonlyArray<EntityRecord>): { readonly entities: ReadonlyArray<EntityRecord>; readonly entitiesMeta?: WireEnvelope["meta"] } => {
  const env = serializeEnvelope(entities)
  return env.meta !== undefined && env.meta.length > 0
    ? { entities: env.json as ReadonlyArray<EntityRecord>, entitiesMeta: env.meta }
    : { entities: env.json as ReadonlyArray<EntityRecord> }
}

const extractErrorPayload = (error: Record<string, unknown>): Record<string, unknown> => {
  const out: Record<string, unknown> = {}
  for (const key of Object.keys(error)) {
    if (key === "stack" || key === "cause") continue
    const v = error[key]
    out[key] = typeof v === "bigint" ? v.toString() : v
  }
  if (!("_tag" in out) && P.isString(error._tag)) out._tag = error._tag
  if (!("message" in out) && P.isString(error.message)) out.message = error.message
  return out
}

const mapFailure = (
  cause: Cause.Cause<unknown>,
  procedure: AnyProcedure | undefined,
  path: string,
  onDefect?: (cause: Cause.Cause<unknown>, path: string) => void
): { readonly status: number; readonly body: Readonly<Record<string, unknown>> } => {
  const errOpt = Cause.hasDies(cause) ? Option.none() : Cause.findErrorOption(cause)
  if (Option.isSome(errOpt)) {
    const err = errOpt.value
    if (err instanceof InvalidInputError || err instanceof InvalidEnvelopeError || err instanceof PayloadTooLargeError) {
      return { status: (err.constructor as { httpStatus?: number }).httpStatus ?? 400, body: extractErrorPayload(err as unknown as Record<string, unknown>) }
    }
    if (P.isObject(err) && P.isString((err as { _tag?: unknown })._tag)) {
      const tag = (err as { _tag: string })._tag
      const reg = procedure?.errors.get(tag)
      if (reg !== undefined) return { status: reg.status, body: extractErrorPayload(err as Record<string, unknown>) }
      if (procedure === undefined || procedure.errors.size === 0) {
        const st = (err.constructor as { httpStatus?: unknown } | undefined)?.httpStatus
        return { status: P.isNumber(st) ? st : 400, body: extractErrorPayload(err as Record<string, unknown>) }
      }
    }
  }
  onDefect?.(cause, path)
  return { status: 500, body: REDACTED }
}

const runProcedure = (proc: AnyProcedure, rawInput: unknown): Effect.Effect<unknown, unknown, any> =>
  Effect.gen(function* () {
    const decoded = Option.isSome(proc.inputSchema)
      ? yield* Schema.decodeUnknownEffect(proc.inputSchema.value)(rawInput).pipe(Effect.mapError((e) => new InvalidInputError({ message: e.message })))
      : rawInput
    return yield* proc.execute(decoded)
  })

const decodeBatchRequest = Schema.decodeUnknownEffect(
  Schema.Struct({
    viewerId: Schema.optional(Schema.String),
    calls: Schema.Array(Schema.Struct({ id: Schema.String, path: Schema.String, input: Schema.optional(Schema.Unknown) }))
  })
)

/** Create a Web-Standard Fetch handler executing each HTTP request (and `/__batch`) inside ONE Effect fiber. */
export function createRpcHandler<TRouter extends Router, R = InferRouterServices<TRouter>>(
  appRouter: TRouter,
  options: [InferRouterServices<TRouter>] extends [never]
    ? RpcHandlerOptions<R> | undefined
    : RpcHandlerOptions<R> & ([InferRouterServices<TRouter>] extends [R] ? {} : { readonly __missingServices: Exclude<InferRouterServices<TRouter>, R> }) = undefined as never
): RpcHandler {
  const opts: RpcHandlerOptions<R> = options ?? {}
  const rawPrefix = (opts.prefix ?? "/rpc").replace(/\/+$/, "")
  const prefix = rawPrefix.startsWith("/") ? rawPrefix : `/${rawPrefix}`
  const maxUploadBytes = opts.maxUploadBytes ?? 10 * 1024 * 1024
  const procedures = flattenRouter(appRouter)
  const ownsRuntime = opts.runtime === undefined && opts.runtimeLayer !== undefined
  const runtime = opts.runtime ?? (opts.runtimeLayer !== undefined ? ManagedRuntime.make(opts.runtimeLayer) : undefined)

  const runExit = <A, E>(effect: Effect.Effect<A, E, any>): Promise<Exit.Exit<A, E>> =>
    runtime !== undefined ? runtime.runPromiseExit(effect as Effect.Effect<A, E, R>) : Effect.runPromiseExit(effect as Effect.Effect<A, E, never>)

  let cachedOpenApi: OpenApiDocument | undefined
  const getOpenApi = (): OpenApiDocument =>
    (cachedOpenApi ??= generateOpenApiDocument(appRouter, { prefix, ...(opts.openapi === false ? {} : (opts.openapi ?? {})) }))

  const handleBatch = async (request: Request): Promise<Response> => {
    const exit = await runExit(
      Effect.gen(function* () {
        const text = yield* Effect.tryPromise({ try: () => request.text(), catch: (c) => new InvalidEnvelopeError({ message: `Failed to read batch body: ${String(c)}` }) })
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
                return { id: call.id, ok: false, status: 404, error: { code: "NOT_FOUND", message: `Procedure '${call.path}' not found` } } satisfies BatchCallResultFailure
              }
              const callExit = yield* Effect.exit(
                Effect.gen(function* () {
                  return yield* runProcedure(proc, call.input === undefined ? undefined : yield* parseWireEnvelope(call.input))
                }).pipe(
                  Effect.provideService(RpcRequest, { request, headers: request.headers, path: call.path, viewerId }),
                  Effect.provideService(EntityPoolCollector, collector)
                )
              )
              if (Exit.isSuccess(callExit)) return { id: call.id, ok: true, data: serializeEnvelope(callExit.value) } satisfies BatchCallResultSuccess
              const mapped = mapFailure(callExit.cause, proc, call.path, opts.onDefect)
              return { id: call.id, ok: false, status: mapped.status, error: mapped.body } satisfies BatchCallResultFailure
            }),
          { concurrency: "unbounded" }
        )
        return { results, ...encodeEntities(yield* collector.drain) } satisfies BatchResponsePayload
      })
    )
    if (Exit.isSuccess(exit)) return jsonResponse(exit.value, 200)
    const mapped = mapFailure(exit.cause, undefined, "__batch", opts.onDefect)
    return jsonResponse(mapped.body, mapped.status)
  }

  const handleSingle = async (request: Request, procPath: string): Promise<Response> => {
    const proc = procedures.get(procPath)
    if (proc === undefined) return jsonResponse({ code: "NOT_FOUND", message: `Procedure '${procPath}' not found` }, 404)
    const isMultipart = (request.headers.get("content-type") ?? "").toLowerCase().includes("multipart/form-data")

    const exit = await runExit(
      Effect.gen(function* () {
        const rawInput = isMultipart ? yield* parseMultipartRequest(request, maxUploadBytes) : yield* parseJsonRequest(request)
        const collector = yield* EntityPoolCollector.make
        const output = yield* runProcedure(proc, rawInput).pipe(
          Effect.provideService(RpcRequest, { request, headers: request.headers, path: procPath, viewerId: Option.fromNullishOr(request.headers.get("x-viewer-id")) }),
          Effect.provideService(EntityPoolCollector, collector)
        )
        return { output, entities: yield* collector.drain }
      })
    )
    if (Exit.isSuccess(exit)) {
      const env = serializeEnvelope(exit.value.output)
      return jsonResponse(exit.value.entities.length > 0 ? { ...env, ...encodeEntities(exit.value.entities) } : env, 200)
    }
    const mapped = mapFailure(exit.cause, proc, procPath, opts.onDefect)
    return jsonResponse(mapped.body, mapped.status)
  }

  const fetchHandler = async (request: Request): Promise<Response> => {
    const pathname = new URL(request.url).pathname
    if (request.method === "GET" && opts.openapi !== false && (pathname === "/openapi.json" || pathname === `${prefix}/openapi.json`)) return jsonResponse(getOpenApi(), 200)
    if (!pathname.startsWith(`${prefix}/`)) return jsonResponse({ code: "NOT_FOUND", message: "Route not found" }, 404)
    if (request.method !== "POST") return jsonResponse({ code: "METHOD_NOT_ALLOWED", message: "RPC endpoints require POST" }, 405)
    const procPath = pathname.slice(prefix.length + 1)
    return procPath === "__batch" ? handleBatch(request) : handleSingle(request, procPath)
  }

  return Object.assign(fetchHandler, {
    dispose: async () => { if (ownsRuntime && runtime !== undefined) await runtime.dispose() },
    openapi: getOpenApi
  })
}
