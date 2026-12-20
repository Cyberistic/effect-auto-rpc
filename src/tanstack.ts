import { Predicate as P } from "effect"
import type { RpcBatchDescriptor, RpcBatchOutcome, RpcBatchResults, RpcCallOptions, RpcClient } from "./client.ts"
import type { AnyProcedure, EntityRecord, InferProcedureInput, InferProcedureOutput, Router } from "./procedure.ts"

export interface TanStackInterceptorContext {
  readonly path: ReadonlyArray<string>
  readonly input: unknown
  readonly headers: Readonly<Record<string, string>>
  readonly keyPrefix: ReadonlyArray<unknown>
}
export type TanStackInterceptor = (ctx: TanStackInterceptorContext) => TanStackInterceptorContext
export interface TanStackQueryUtilsOptions {
  readonly interceptors?: ReadonlyArray<TanStackInterceptor> | undefined
  readonly onEntities?: ((entities: ReadonlyArray<EntityRecord>) => void | Promise<void>) | undefined
}
export interface QueryStateLike {
  readonly dataUpdatedAt?: number | undefined
  readonly isInvalidated?: boolean | undefined
}
export interface QueryClientLike {
  setQueryData(queryKey: ReadonlyArray<unknown>, updater: unknown): unknown
  getQueryData?(queryKey: ReadonlyArray<unknown>): unknown
  getQueryState?(queryKey: ReadonlyArray<unknown>): QueryStateLike | undefined
}
export interface PrefetchRouteDiffOptions extends RpcCallOptions {
  /** Treat cached entries younger than `staleTimeMs` as fresh hits and skip fetching them (default `30_000`). */
  readonly staleTimeMs?: number | undefined
  /** Optional clock override for deterministic tests. */
  readonly nowMs?: number | undefined
  /** Optional local entity/semantic resolver (e.g. TanStack DB or `SemanticSetCache`) to satisfy calls in 0 ms without HTTP. */
  readonly resolveLocal?: (id: string, descriptor: RpcBatchDescriptor<any>) => unknown | undefined
}
export interface PrefetchRouteDiffOutcome<T> extends RpcBatchOutcome<T> {
  readonly fetchedKeys: ReadonlyArray<string>
  readonly cacheHitKeys: ReadonlyArray<string>
}
export interface TanStackQueryFunctionContext<TPageParam = unknown> {
  readonly signal?: AbortSignal | undefined
  readonly pageParam?: TPageParam | undefined
}
export type TanStackQueryOptions<TOutput, TExtra extends Record<string, unknown> = {}> = {
  readonly queryKey: ReadonlyArray<unknown>
  readonly queryFn: (ctx?: TanStackQueryFunctionContext) => Promise<TOutput>
} & TExtra
export type TanStackInfiniteQueryOptions<TOutput, TPageParam, TExtra extends Record<string, unknown> = {}> = {
  readonly queryKey: ReadonlyArray<unknown>
  readonly initialPageParam: TPageParam
  readonly queryFn: (ctx: TanStackQueryFunctionContext<TPageParam>) => Promise<TOutput>
} & TExtra
export type TanStackMutationOptions<TInput, TOutput, TExtra extends Record<string, unknown> = {}> = {
  readonly mutationKey: ReadonlyArray<unknown>
  readonly mutationFn: (input: TInput) => Promise<TOutput>
} & TExtra

type IsOptionalInput<Input> = 0 extends 1 & Input ? false : [undefined] extends [Input] ? true : [Input] extends [void | undefined] ? true : false

export type TanStackProcedureUtils<TInput, TOutput> = {
  readonly key: (input?: TInput | { readonly input?: TInput }) => ReadonlyArray<unknown>
  readonly queryKey: (input?: TInput | { readonly input?: TInput }) => ReadonlyArray<unknown>
  readonly call: IsOptionalInput<TInput> extends true
    ? (input?: TInput, options?: RpcCallOptions) => Promise<TOutput>
    : (input: TInput, options?: RpcCallOptions) => Promise<TOutput>
  readonly queryOptions: IsOptionalInput<TInput> extends true
    ? <TExtra extends Record<string, unknown> = {}>(options?: ({ readonly input?: TInput } & TExtra) | undefined) => TanStackQueryOptions<TOutput, Omit<TExtra, "input">>
    : {
        <TExtra extends Record<string, unknown> = {}>(options: { readonly input: TInput } & TExtra): TanStackQueryOptions<TOutput, Omit<TExtra, "input">>
        <TExtra extends Record<string, unknown> = {}>(input: TInput, extra?: TExtra): TanStackQueryOptions<TOutput, TExtra>
      }
  readonly infiniteOptions: <TPageParam, TExtra extends Record<string, unknown> = {}>(
    options: {
      readonly input: (pageParam: TPageParam) => TInput
      readonly initialPageParam: TPageParam
    } & TExtra
  ) => TanStackInfiniteQueryOptions<TOutput, TPageParam, Omit<TExtra, "input" | "initialPageParam">>
  readonly mutationOptions: <TExtra extends Record<string, unknown> = {}>(extra?: TExtra) => TanStackMutationOptions<TInput, TOutput, TExtra>
  readonly $call: IsOptionalInput<TInput> extends true ? (input?: TInput) => RpcBatchDescriptor<TOutput> : (input: TInput) => RpcBatchDescriptor<TOutput>
}

export type TanStackRouterUtils<R extends Router> = {
  readonly [K in keyof R]: R[K] extends AnyProcedure
    ? TanStackProcedureUtils<InferProcedureInput<R[K]>, InferProcedureOutput<R[K]>>
    : R[K] extends Router ? TanStackRouterUtils<R[K]> & { readonly key: () => ReadonlyArray<unknown>; readonly queryKey: () => ReadonlyArray<unknown> } : never
}

export type TanStackQueryUtils<R extends Router> = TanStackRouterUtils<R> & {
  readonly key: () => ReadonlyArray<unknown>
  readonly queryKey: () => ReadonlyArray<unknown>
  readonly scope: (...interceptors: ReadonlyArray<TanStackInterceptor>) => TanStackQueryUtils<R>
  readonly prefetchDiff: <const T extends Record<string, RpcBatchDescriptor<any>>>(
    queryClient: QueryClientLike,
    calls: T,
    options?: RpcCallOptions
  ) => Promise<RpcBatchOutcome<RpcBatchResults<T>>>
  /**
   * Client-side diff navigation & hover prefetch: drops every fresh `queryClient` hit and
   * local entity/semantic hit before touching the network, packing ONLY misses into 1 `/__batch`
   * request (with `AbortSignal` canceling the server Effect fiber on hover-out!).
   */
  readonly prefetchRouteDiff: <const T extends Record<string, RpcBatchDescriptor<any>>>(
    queryClient: QueryClientLike,
    calls: T,
    options?: PrefetchRouteDiffOptions
  ) => Promise<PrefetchRouteDiffOutcome<RpcBatchResults<T>>>
}

/** Project-scoping interceptor: prefixes keys with `["project", projectId]`, sets `x-project-id`, and optionally injects `projectId`. */
export const inProject = (projectId: string, options?: { readonly injectInput?: boolean | undefined }): TanStackInterceptor => (ctx) => ({
  ...ctx,
  keyPrefix: [...ctx.keyPrefix, "project", projectId],
  headers: { ...ctx.headers, "x-project-id": projectId },
  input: options?.injectInput && P.isObject(ctx.input) && !Array.isArray(ctx.input)
    ? { projectId, ...(ctx.input as Record<string, unknown>) }
    : ctx.input
})

const QUERY_OPTION_KEYS = new Set([
  "staleTime", "gcTime", "enabled", "refetchInterval", "refetchIntervalInBackground",
  "refetchOnMount", "refetchOnWindowFocus", "refetchOnReconnect", "retry", "retryDelay",
  "retryOnMount", "select", "placeholderData", "initialData", "initialDataUpdatedAt",
  "meta", "throwOnError", "networkMode", "structuralSharing", "notifyOnChangeProps", "subscribed"
])

const isWrappedInput = (v: unknown): v is { readonly input: unknown } => P.isObject(v) && !Array.isArray(v) && "input" in v
const isQueryOptionsBag = (v: unknown): v is Record<string, unknown> =>
  P.isObject(v) && !Array.isArray(v) && Object.keys(v).length > 0 && Object.keys(v).every((k) => QUERY_OPTION_KEYS.has(k))
const runInterceptors = (interceptors: ReadonlyArray<TanStackInterceptor>, path: ReadonlyArray<string>, input: unknown) =>
  interceptors.reduce<TanStackInterceptorContext>((ctx, fn) => fn(ctx), { path, input, headers: {}, keyPrefix: [] })
const buildKey = (prefix: ReadonlyArray<unknown>, path: ReadonlyArray<string>, input: unknown): ReadonlyArray<unknown> =>
  input === undefined ? [...prefix, path] : [...prefix, path, { input }]
const getLeaf = (client: RpcClient<any>, segments: ReadonlyArray<string>) =>
  segments.reduce<any>((acc, seg) => acc[seg], client) as (input?: unknown, options?: RpcCallOptions) => Promise<unknown>

/** Create a TanStack Query v5 + TanStack DB proxy around an `effect-auto-rpc` client. */
export const createTanStackQueryUtils = <TRouter extends Router>(
  client: RpcClient<TRouter>,
  options: TanStackQueryUtilsOptions = {}
): TanStackQueryUtils<TRouter> => {
  const interceptors = options.interceptors ?? []

  const makeProxy = (segments: ReadonlyArray<string>): unknown =>
    new Proxy({}, {
      get(_target, prop) {
        if (typeof prop === "symbol") return undefined
        if (segments.length === 0 && prop === "scope") {
          return (...more: ReadonlyArray<TanStackInterceptor>) =>
            createTanStackQueryUtils(client, { ...options, interceptors: [...interceptors, ...more] })
        }
        if (segments.length === 0 && prop === "prefetchDiff") {
          return async (queryClient: QueryClientLike, calls: Record<string, RpcBatchDescriptor<any>>, callOpts?: RpcCallOptions) => {
            const transformed: Record<string, RpcBatchDescriptor<any>> = {}
            const keys = new Map<string, ReadonlyArray<unknown>>()
            const mergedHeaders: Record<string, string> = {}
            for (const [id, d] of Object.entries(calls)) {
              const segs = d.path.split("/")
              const ctx = runInterceptors(interceptors, segs, d.input)
              Object.assign(mergedHeaders, ctx.headers)
              keys.set(id, buildKey(ctx.keyPrefix, segs, ctx.input))
              transformed[id] = { _tag: "RpcBatchDescriptor", path: d.path, input: ctx.input }
            }
            const headers = new Headers(mergedHeaders)
            if (callOpts?.headers !== undefined) new Headers(callOpts.headers).forEach((v, k) => headers.set(k, v))
            const outcome = await client.$batch(transformed, { ...callOpts, headers })
            for (const [id, value] of Object.entries(outcome.results)) {
              const key = keys.get(id)
              if (key !== undefined) queryClient.setQueryData(key, value)
            }
            if (outcome.entities.length > 0 && options.onEntities) await options.onEntities(outcome.entities)
            return outcome
          }
        }
        if (segments.length === 0 && prop === "prefetchRouteDiff") {
          return async (queryClient: QueryClientLike, calls: Record<string, RpcBatchDescriptor<any>>, callOpts?: PrefetchRouteDiffOptions) => {
            const staleTimeMs = callOpts?.staleTimeMs ?? 30_000
            const now = callOpts?.nowMs ?? Date.now()
            const missedCalls: Record<string, RpcBatchDescriptor<any>> = {}
            const missedKeys = new Map<string, ReadonlyArray<unknown>>()
            const mergedHeaders: Record<string, string> = {}
            const results: Record<string, unknown> = {}
            const cacheHitKeys: Array<string> = []
            const fetchedKeys: Array<string> = []

            for (const [id, d] of Object.entries(calls)) {
              const segs = d.path.split("/")
              const ctx = runInterceptors(interceptors, segs, d.input)
              const qk = buildKey(ctx.keyPrefix, segs, ctx.input)

              const existing = queryClient.getQueryData?.(qk)
              const state = queryClient.getQueryState?.(qk)
              const isFresh =
                existing !== undefined &&
                state?.isInvalidated !== true &&
                (state?.dataUpdatedAt === undefined || now - state.dataUpdatedAt < staleTimeMs)

              if (isFresh) {
                results[id] = existing
                cacheHitKeys.push(id)
                continue
              }

              const localHit = callOpts?.resolveLocal?.(id, d)
              if (localHit !== undefined) {
                results[id] = localHit
                queryClient.setQueryData(qk, localHit)
                cacheHitKeys.push(id)
                continue
              }

              Object.assign(mergedHeaders, ctx.headers)
              missedKeys.set(id, qk)
              missedCalls[id] = { _tag: "RpcBatchDescriptor", path: d.path, input: ctx.input }
              fetchedKeys.push(id)
            }

            if (fetchedKeys.length === 0) {
              return { results, entities: [], fetchedKeys, cacheHitKeys }
            }

            const headers = new Headers(mergedHeaders)
            if (callOpts?.headers !== undefined) new Headers(callOpts.headers).forEach((v, k) => headers.set(k, v))
            const outcome = await client.$batch(missedCalls, { ...callOpts, headers })
            for (const [id, value] of Object.entries(outcome.results)) {
              results[id] = value
              const key = missedKeys.get(id)
              if (key !== undefined) queryClient.setQueryData(key, value)
            }
            if (outcome.entities.length > 0 && options.onEntities) await options.onEntities(outcome.entities)
            return { results, entities: outcome.entities, fetchedKeys, cacheHitKeys }
          }
        }
        if (prop === "key" || prop === "queryKey") {
          return (arg?: unknown) => {
            const ctx = runInterceptors(interceptors, segments, isWrappedInput(arg) ? arg.input : arg)
            return buildKey(ctx.keyPrefix, segments, ctx.input)
          }
        }
        if (prop === "call") {
          return (input?: unknown, callOpts?: RpcCallOptions) => {
            const ctx = runInterceptors(interceptors, segments, input)
            const headers = new Headers(ctx.headers)
            if (callOpts?.headers !== undefined) new Headers(callOpts.headers).forEach((v, k) => headers.set(k, v))
            return getLeaf(client, segments)(ctx.input, { ...callOpts, headers })
          }
        }
        if (prop === "queryOptions") {
          return (arg?: unknown, extraArg?: Record<string, unknown>) => {
            const [rawInput, extra] =
              extraArg !== undefined ? [arg, extraArg]
              : isWrappedInput(arg) ? [arg.input, Object.fromEntries(Object.entries(arg).filter(([k]) => k !== "input"))]
              : isQueryOptionsBag(arg) ? [undefined, arg]
              : [arg, {}]
            const ctx = runInterceptors(interceptors, segments, rawInput)
            const leaf = getLeaf(client, segments)
            return {
              ...extra,
              queryKey: buildKey(ctx.keyPrefix, segments, ctx.input),
              queryFn: (fnCtx?: TanStackQueryFunctionContext) =>
                leaf(ctx.input, { headers: ctx.headers, ...(fnCtx?.signal !== undefined ? { signal: fnCtx.signal } : {}) })
            }
          }
        }
        if (prop === "infiniteOptions") {
          return (arg: { readonly input: (pageParam: unknown) => unknown; readonly initialPageParam: unknown } & Record<string, unknown>) => {
            const { input: inputFn, initialPageParam, ...extra } = arg
            const initialCtx = runInterceptors(interceptors, segments, inputFn(initialPageParam))
            const leaf = getLeaf(client, segments)
            return {
              ...extra,
              initialPageParam,
              queryKey: [...buildKey(initialCtx.keyPrefix, segments, initialCtx.input), "infinite"] as const,
              queryFn: (fnCtx?: TanStackQueryFunctionContext) => {
                const pageInput = inputFn(fnCtx?.pageParam !== undefined ? fnCtx.pageParam : initialPageParam)
                const ctx = runInterceptors(interceptors, segments, pageInput)
                return leaf(ctx.input, { headers: ctx.headers, ...(fnCtx?.signal !== undefined ? { signal: fnCtx.signal } : {}) })
              }
            }
          }
        }
        if (prop === "mutationOptions") {
          return (extra?: Record<string, unknown>) => {
            const base = runInterceptors(interceptors, segments, undefined)
            const leaf = getLeaf(client, segments)
            return {
              ...(extra ?? {}),
              mutationKey: buildKey(base.keyPrefix, segments, undefined),
              mutationFn: (input: unknown) => {
                const ctx = runInterceptors(interceptors, segments, input)
                return leaf(ctx.input, { headers: ctx.headers })
              }
            }
          }
        }
        if (prop === "$call") return (input?: unknown): RpcBatchDescriptor => ({ _tag: "RpcBatchDescriptor", path: segments.join("/"), input })
        return makeProxy([...segments, String(prop)])
      }
    })
  return makeProxy([]) as TanStackQueryUtils<TRouter>
}
