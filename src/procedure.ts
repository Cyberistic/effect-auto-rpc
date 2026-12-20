import { Context, Effect, Layer, Option, Predicate as P, Ref, Schema, SchemaAST } from "effect"
import type { HttpServerRequest } from "effect/http"

/** Per-request HTTP & procedure metadata automatically provided inside every RPC request fiber. */
export class RpcRequest extends Context.Service<
  RpcRequest,
  {
    readonly request: Request
    readonly headers: Headers
    readonly path: string
    readonly viewerId: Option.Option<string>
    readonly annotations: Context.Context<never>
  }
>()("effect-auto-rpc/RpcRequest") {}

export interface EntityRecord {
  readonly table: string
  readonly pk: string | number
  readonly record: Readonly<Record<string, unknown>>
  /** Optional mutation op for write-through `RETURNING` patching (`"upsert"` default, `"delete"` evicts PK). */
  readonly op?: "upsert" | "delete" | undefined
}

/** Per-request deduplicating entity pool collector for TanStack DB / Cut Planner hydration & `RETURNING` write-through patching. */
export class EntityPoolCollector extends Context.Service<
  EntityPoolCollector,
  {
    readonly add: (entity: EntityRecord) => Effect.Effect<void>
    readonly addMany: (entities: ReadonlyArray<EntityRecord>) => Effect.Effect<void>
    readonly remove: (target: { readonly table: string; readonly pk: string | number }) => Effect.Effect<void>
    readonly drain: Effect.Effect<ReadonlyArray<EntityRecord>>
  }
>()("effect-auto-rpc/EntityPoolCollector") {
  static readonly make: Effect.Effect<EntityPoolCollector["Service"]> = Effect.gen(function* () {
    const store = yield* Ref.make<ReadonlyMap<string, EntityRecord>>(new Map())
    const addMany = (entities: ReadonlyArray<EntityRecord>): Effect.Effect<void> =>
      entities.length === 0
        ? Effect.void
        : Ref.update(store, (cur) => {
            const next = new Map(cur)
            for (const e of entities) next.set(`${e.table}:${String(e.pk)}`, e)
            return next
          })
    return EntityPoolCollector.of({
      add: (entity) => addMany([entity]),
      addMany,
      remove: ({ table, pk }) => addMany([{ table, pk, op: "delete", record: {} }]),
      drain: Ref.get(store).pipe(Effect.map((m) => Array.from(m.values())))
    })
  })

  static readonly layer: Layer.Layer<EntityPoolCollector> = Layer.effect(EntityPoolCollector, EntityPoolCollector.make)
}

export type BuiltinRpcServices = RpcRequest | EntityPoolCollector | HttpServerRequest.HttpServerRequest

export class InvalidInputError extends Schema.TaggedError<InvalidInputError>()("InvalidInputError", { message: Schema.String }) {
  static readonly httpStatus = 400
}

export interface RpcProcedureMeta {
  readonly summary?: string | undefined
  readonly description?: string | undefined
  readonly tags?: ReadonlyArray<string> | undefined
  readonly deprecated?: boolean | undefined
  readonly extensions?: Readonly<Record<string, unknown>> | undefined
}
export interface RpcErrorSpec<S extends Schema.Top = Schema.Top> { readonly schema: S; readonly status: number; readonly tag?: string | undefined }
export type RpcErrorInput = Schema.Top | RpcErrorSpec
export interface RegisteredRpcError { readonly tag: string; readonly schema: Schema.Top; readonly status: number }

export const httpError = <S extends Schema.Top>(schema: S, status: number): RpcErrorSpec<S> => ({ schema, status })

/** Read HTTP status from Effect v4 `HttpApiSchema.status(code)` annotations (`ast.context.annotations` / `ast.annotations`) or `static readonly httpStatus`. */
export const resolveErrorHttpStatus = (schema: Schema.Top, fallback = 400): number => {
  const keyAnn = (schema.ast as { readonly context?: { readonly annotations?: { readonly httpApiStatus?: unknown } } }).context?.annotations?.httpApiStatus
  if (P.isNumber(keyAnn)) return keyAnn
  const ann = SchemaAST.resolve(schema.ast) as { readonly httpApiStatus?: unknown } | undefined
  if (P.isNumber(ann?.httpApiStatus)) return ann.httpApiStatus
  const direct = (schema.ast.annotations as { readonly httpApiStatus?: unknown } | undefined)?.httpApiStatus
  if (P.isNumber(direct)) return direct
  const staticStatus = (schema as { httpStatus?: unknown }).httpStatus
  return P.isNumber(staticStatus) ? staticStatus : fallback
}

type ExtractErrorType<T> = T extends RpcErrorSpec<infer S> ? S["Type"] : T extends Schema.Top ? T["Type"] : never
type ExtractErrorsFromInput<T> = T extends ReadonlyArray<RpcErrorInput>
  ? ExtractErrorType<T[number]>
  : T extends Readonly<Record<string, RpcErrorInput>> ? ExtractErrorType<T[keyof T]> : never

export interface RpcWrapContext<Input = unknown> {
  readonly path: string
  readonly input: Input
  readonly annotations: Context.Context<never>
}

/** Composable around-middleware wrapping handler execution (provide services, short-circuit, capture output, or map/recover errors). */
export type RpcWrapMiddleware<Input = any, Provides = never, ME = never, MR = never> = (
  next: Effect.Effect<any, any, Provides>,
  ctx: RpcWrapContext<Input>
) => Effect.Effect<any, ME, MR>

export type RpcMiddlewareEntry =
  | { readonly kind: "layer"; readonly layer: Layer.Layer<any, any, any> }
  | { readonly kind: "effect"; readonly effect: Effect.Effect<unknown, any, any> }
  | { readonly kind: "wrap"; readonly wrap: RpcWrapMiddleware<any, any, any, any> }

export interface Procedure<Input = any, Output = any, Errors = any, Services = any, WireInput = Input> {
  readonly _tag: "EffectAutoRpcProcedure"
  readonly inputSchema: Option.Option<Schema.Top>
  readonly outputSchema: Option.Option<Schema.Top>
  readonly errors: ReadonlyMap<string, RegisteredRpcError>
  readonly middlewares: ReadonlyArray<RpcMiddlewareEntry>
  readonly meta: RpcProcedureMeta
  readonly annotations: Context.Context<never>
  readonly execute: (input: Input, path?: string) => Effect.Effect<Output, Errors, Services | BuiltinRpcServices>
  readonly _types?: { readonly input: Input; readonly wireInput: WireInput; readonly output: Output; readonly errors: Errors; readonly services: Services }
}

export type AnyProcedure = Procedure<any, any, any, any, any>
export interface Router { readonly [key: string]: AnyProcedure | Router }

export const isProcedure = (value: unknown): value is AnyProcedure =>
  P.isObject(value) && (value as { _tag?: unknown })._tag === "EffectAutoRpcProcedure"

const extractErrorTag = (schema: Schema.Top, fallback?: string): string => {
  const lit = ((schema as { fields?: Record<string, Schema.Top> }).fields?._tag?.ast as { literal?: unknown } | undefined)?.literal
  if (P.isString(lit)) return lit
  const id = (schema as { identifier?: unknown }).identifier ?? (schema.ast.annotations as Record<string, unknown> | undefined)?.identifier
  return P.isString(id) && id.length > 0 ? id : (fallback ?? "RpcError")
}

const isErrorSpec = (item: RpcErrorInput): item is RpcErrorSpec =>
  !Schema.isSchema(item) && P.isObject(item) && "schema" in item && "status" in item

const normalizeErrorInputs = (
  input: ReadonlyArray<RpcErrorInput> | Readonly<Record<string, RpcErrorInput>>
): ReadonlyArray<RegisteredRpcError> =>
  (Array.isArray(input) ? input.map((v) => [undefined, v] as const) : Object.entries(input)).map(([key, item]) => {
    const spec = isErrorSpec(item) ? item : undefined
    const schema = spec ? spec.schema : (item as Schema.Top)
    const status = spec ? spec.status : resolveErrorHttpStatus(schema, 400)
    return { tag: spec?.tag ?? extractErrorTag(schema, key), schema, status }
  })

interface BuilderState {
  readonly inputSchema: Option.Option<Schema.Top>
  readonly outputSchema: Option.Option<Schema.Top>
  readonly errors: ReadonlyMap<string, RegisteredRpcError>
  readonly middlewares: ReadonlyArray<RpcMiddlewareEntry>
  readonly meta: RpcProcedureMeta
  readonly annotations: Context.Context<never>
}

export interface ProcedureBuilder<Input, Output, OutputLocked extends boolean, Errors, Provided, Required, WireInput = Input> {
  meta(meta: RpcProcedureMeta): ProcedureBuilder<Input, Output, OutputLocked, Errors, Provided, Required, WireInput>
  /** Attach any Effect v4 `Context.Service` / `Context.Reference` annotation (e.g. `OpenApi.Summary`, `OpenApi.Exclude`, or custom domain tags). */
  annotate<I, S>(service: Context.Key<I, S>, value: S): ProcedureBuilder<Input, Output, OutputLocked, Errors, Provided, Required, WireInput>
  /** Merge an Effect `Context` of annotations onto this procedure. */
  annotateContext<I>(context: Context.Context<I>): ProcedureBuilder<Input, Output, OutputLocked, Errors, Provided, Required, WireInput>
  input<S extends Schema.Top>(schema: S): ProcedureBuilder<S["Type"], Output, OutputLocked, Errors, Provided, Required | Exclude<S["DecodingServices"], Provided | BuiltinRpcServices>, S["Encoded"]>
  output<S extends Schema.Top>(schema: S): ProcedureBuilder<Input, S["Type"], true, Errors, Provided, Required | Exclude<S["DecodingServices"], Provided | BuiltinRpcServices>, WireInput>
  errors<const Specs extends ReadonlyArray<RpcErrorInput> | Readonly<Record<string, RpcErrorInput>>>(specs: Specs): ProcedureBuilder<Input, Output, OutputLocked, Errors | ExtractErrorsFromInput<Specs>, Provided, Required, WireInput>
  use<Provides, ME, MR>(middleware: Layer.Layer<Provides, ME, MR>): ProcedureBuilder<Input, Output, OutputLocked, Errors | ME, Provided | Provides, Required | Exclude<MR, Provided | BuiltinRpcServices>, WireInput>
  use<ME, MR>(guard: Effect.Effect<unknown, ME, MR>): ProcedureBuilder<Input, Output, OutputLocked, Errors | ME, Provided, Required | Exclude<MR, Provided | BuiltinRpcServices>, WireInput>
  /** Around-middleware wrapping `next` (provide services, inspect/transform output, or map/recover failures). */
  wrap<Provides = never, ME = never, MR = never>(
    middleware: RpcWrapMiddleware<Input, Provides, ME, MR>
  ): ProcedureBuilder<Input, Output, OutputLocked, Errors | ME, Provided | Provides, Required | Exclude<MR, Provided | BuiltinRpcServices>, WireInput>
  handler<A extends OutputLocked extends true ? Output : unknown, E, R>(
    fn: (input: Input) => Effect.Effect<A, E, R>
  ): Procedure<Input, OutputLocked extends true ? Output : A, Errors | E, Required | Exclude<R, Provided | BuiltinRpcServices>, WireInput>
}

const makeBuilder = <I, O, L extends boolean, E, P, R, W = I>(state: BuilderState): ProcedureBuilder<I, O, L, E, P, R, W> => ({
  meta: (meta) => makeBuilder({ ...state, meta: { ...state.meta, ...meta, extensions: meta.extensions ? { ...state.meta.extensions, ...meta.extensions } : state.meta.extensions } }),
  annotate: (service, value) => makeBuilder({ ...state, annotations: Context.add(state.annotations, service as Context.Key<any, any>, value) as Context.Context<never> }),
  annotateContext: (ctx) => makeBuilder({ ...state, annotations: Context.merge(state.annotations, ctx) as Context.Context<never> }),
  input: (schema) => makeBuilder({ ...state, inputSchema: Option.some(schema) }),
  output: (schema) => makeBuilder({ ...state, outputSchema: Option.some(schema) }),
  errors: (specs) => {
    const merged = new Map(state.errors)
    for (const entry of normalizeErrorInputs(specs)) merged.set(entry.tag, entry)
    return makeBuilder({ ...state, errors: merged })
  },
  use(mw: Layer.Layer<any, any, any> | Effect.Effect<unknown, any, any>): any {
    const entry: RpcMiddlewareEntry = Layer.isLayer(mw) ? { kind: "layer", layer: mw } : { kind: "effect", effect: mw }
    return makeBuilder({ ...state, middlewares: [...state.middlewares, entry] })
  },
  wrap(middleware: RpcWrapMiddleware<any, any, any, any>): any {
    return makeBuilder({ ...state, middlewares: [...state.middlewares, { kind: "wrap", wrap: middleware }] })
  },
  handler(fn) {
    const validateOutput = Option.map(state.outputSchema, (s) => Schema.decodeUnknownEffect(Schema.toType(s)))
    return {
      _tag: "EffectAutoRpcProcedure",
      ...state,
      execute: (input, path = "anonymous") => {
        let program: Effect.Effect<any, any, any> = Effect.suspend(() => fn(input))
        if (Option.isSome(validateOutput)) {
          const check = validateOutput.value
          program = program.pipe(Effect.flatMap((res) => check(res).pipe(Effect.orDie)))
        }
        const wrapCtx: RpcWrapContext<any> = { path, input, annotations: state.annotations }
        for (let i = state.middlewares.length - 1; i >= 0; i--) {
          const mw = state.middlewares[i]!
          if (mw.kind === "layer") program = program.pipe(Effect.provide(mw.layer, { local: true }))
          else if (mw.kind === "effect") program = Effect.andThen(mw.effect, program)
          else program = mw.wrap(program, wrapCtx)
        }
        return program.pipe(Effect.withSpan(`rpc.${path}`)) as Effect.Effect<any, any, any>
      }
    }
  }
})

/** Root immutable Effect v4 procedure builder. */
export const rpc: ProcedureBuilder<void, unknown, false, never, never, never> = makeBuilder({
  inputSchema: Option.none(),
  outputSchema: Option.none(),
  errors: new Map(),
  middlewares: [],
  meta: {},
  annotations: Context.empty()
})

export const router = <const T extends Router>(definition: T): T => definition

export const flattenRouter = (root: Router): ReadonlyMap<string, AnyProcedure> => {
  const out = new Map<string, AnyProcedure>()
  const walk = (node: Router, prefix: ReadonlyArray<string>): void => {
    for (const [key, value] of Object.entries(node)) {
      const next = [...prefix, key]
      if (isProcedure(value)) out.set(next.join("/"), value)
      else if (P.isObject(value)) walk(value, next)
    }
  }
  walk(root, [])
  return out
}

/** Wire input type accepted by HTTP/direct/TanStack callers (`S["Encoded"]`). */
export type InferProcedureInput<P> = P extends Procedure<any, any, any, any, infer W> ? W : never
/** Decoded input type received inside `.handler(input => ...)` (`S["Type"]`). */
export type InferProcedureDecodedInput<P> = P extends Procedure<infer I, any, any, any, any> ? I : never
export type InferProcedureOutput<P> = P extends Procedure<any, infer O, any, any, any> ? O : never
export type InferProcedureError<P> = P extends Procedure<any, any, infer E, any, any> ? E : never
export type InferProcedureServices<P> = P extends Procedure<any, any, any, infer R, any> ? R : never

export type InferRouterInputs<R extends Router> = {
  readonly [K in keyof R]: R[K] extends AnyProcedure ? InferProcedureInput<R[K]> : R[K] extends Router ? InferRouterInputs<R[K]> : never
}
export type InferRouterOutputs<R extends Router> = {
  readonly [K in keyof R]: R[K] extends AnyProcedure ? InferProcedureOutput<R[K]> : R[K] extends Router ? InferRouterOutputs<R[K]> : never
}
export type InferRouterErrors<R extends Router> = {
  readonly [K in keyof R]: R[K] extends AnyProcedure ? InferProcedureError<R[K]> : R[K] extends Router ? InferRouterErrors<R[K]> : never
}
export type InferRouterServices<R extends Router> = {
  [K in keyof R]: R[K] extends AnyProcedure ? InferProcedureServices<R[K]> : R[K] extends Router ? InferRouterServices<R[K]> : never
}[keyof R]
