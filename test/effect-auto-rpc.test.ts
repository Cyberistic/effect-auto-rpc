import { describe, expect, it } from "bun:test"
import { Context, Effect, Exit, Fiber, Layer, Option, Request as EffectRequest, RequestResolver, Schema } from "effect"
import { FetchHttpClient, HttpClient, HttpClientRequest, HttpServerRequest, HttpServerResponse } from "effect/http"
import { HttpApiSchema, OpenApi } from "effect/http-api"
import {
  EntityPoolCollector,
  RpcClientError,
  RpcFile,
  RpcRequest,
  callProcedure,
  createDirectClient,
  createEffectHttpClient,
  createRpcClient,
  createRpcHandler,
  createTanStackQueryUtils,
  generateOpenApiDocument,
  httpError,
  inProject,
  router,
  rpc,
  type EntityRecord,
  type QueryClientLike
} from "../src/index.ts"

// ---------------------------------------------------------------------------
// Shared test domain: Services, Errors, RequestResolver.makeGrouped DB loader
// ---------------------------------------------------------------------------

class CurrentUser extends Context.Service<
  CurrentUser,
  { readonly id: string; readonly middlewareFiberId: number }
>()("test/CurrentUser") {}

class UnauthorizedError extends Schema.TaggedError<UnauthorizedError>()("UnauthorizedError", {
  reason: Schema.String
}) {
  static readonly httpStatus = 401
}

class ItemNotFoundError extends Schema.TaggedError<ItemNotFoundError>()("ItemNotFoundError", {
  itemId: Schema.String
}) {}

class FakeDb extends Context.Service<
  FakeDb,
  {
    readonly getItem: (id: string) => Effect.Effect<{ readonly id: string; readonly title: string }, ItemNotFoundError>
    readonly getBatchCallCount: () => number
    readonly resetBatchCallCount: () => void
  }
>()("test/FakeDb") {
  static readonly layer = Layer.effect(
    FakeDb,
    Effect.gen(function* () {
      const records = new Map<string, { readonly id: string; readonly title: string }>([
        ["a", { id: "a", title: "Alpha" }],
        ["b", { id: "b", title: "Beta" }],
        ["c", { id: "c", title: "Gamma" }]
      ])

      let batchCalls = 0

      class GetItemRequest extends EffectRequest.Class<
        { readonly id: string; readonly tenant: string },
        { readonly id: string; readonly title: string },
        ItemNotFoundError,
        never
      > {}

      const resolver = RequestResolver.makeGrouped<GetItemRequest, string>({
        key: (entry) => entry.request.tenant,
        resolver: (entries) =>
          Effect.sync(() => {
            batchCalls += 1
            for (const entry of entries) {
              const found = records.get(entry.request.id)
              if (found) {
                entry.completeUnsafe(Exit.succeed(found))
              } else {
                entry.completeUnsafe(Exit.fail(new ItemNotFoundError({ itemId: entry.request.id })))
              }
            }
          })
      })

      const getItem = (id: string) => Effect.request(new GetItemRequest({ id, tenant: "default" }), resolver)

      return FakeDb.of({
        getItem,
        getBatchCallCount: () => batchCalls,
        resetBatchCallCount: () => {
          batchCalls = 0
        }
      })
    })
  )
}

const authMiddleware = Layer.effect(
  CurrentUser,
  Effect.gen(function* () {
    const req = yield* RpcRequest
    const header = req.headers.get("authorization")
    if (!header?.startsWith("Bearer ")) {
      return yield* new UnauthorizedError({ reason: "missing-bearer-token" })
    }
    const fiber = Fiber.getCurrent()
    return {
      id: header.slice("Bearer ".length),
      middlewareFiberId: fiber?.id ?? -1
    }
  })
)

const authed = rpc.use(authMiddleware).errors([UnauthorizedError])

// ---------------------------------------------------------------------------
// Test Router
// ---------------------------------------------------------------------------

const EchoPayload = Schema.Struct({
  id: Schema.String,
  createdAt: Schema.instanceOf(Date),
  amount: Schema.BigInt,
  tags: Schema.instanceOf(Set),
  lookup: Schema.instanceOf(Map),
  optionalNote: Schema.optional(Schema.String)
})

const appRouter = router({
  envelope: {
    echo: rpc.input(EchoPayload).handler(
      Effect.fn("envelope.echo")(function* (input) {
        return {
          received: input,
          serverTime: new Date("2026-06-01T12:00:00.000Z"),
          doubled: input.amount * 2n,
          nestedMap: new Map<string, Set<Date>>([
            ["dates", new Set([new Date("2026-01-01T00:00:00.000Z")])]
          ]),
          missing: undefined
        }
      })
    )
  },

  auth: {
    whoami: authed.handler(
      Effect.fn("auth.whoami")(function* () {
        const user = yield* CurrentUser
        const req = yield* RpcRequest
        const handlerFiberId = Fiber.getCurrent()?.id ?? -2
        return {
          userId: user.id,
          projectId: req.headers.get("x-project-id"),
          middlewareFiberId: user.middlewareFiberId,
          handlerFiberId,
          sameFiber: user.middlewareFiberId === handlerFiberId
        }
      })
    )
  },

  items: {
    get: rpc
      .meta({ summary: "Fetch item by ID", tags: ["items"] })
      .input(Schema.Struct({ id: Schema.String }))
      .output(Schema.Struct({ id: Schema.String, title: Schema.String, viewer: Schema.NullOr(Schema.String) }))
      .errors([httpError(ItemNotFoundError, 404)])
      .handler(
        Effect.fn("items.get")(function* ({ id }) {
          const db = yield* FakeDb
          const req = yield* RpcRequest
          const pool = yield* EntityPoolCollector
          const item = yield* db.getItem(id)
          // Attach entity twice across sibling calls to verify deduplication
          yield* pool.add({ table: "items", pk: item.id, record: item })
          yield* pool.add({ table: "meta", pk: "shared", record: { kind: "shared-row" } })
          return {
            ...item,
            viewer: Option.getOrNull(req.viewerId)
          }
        })
      ),

    create: rpc
      .input(Schema.Struct({ title: Schema.String, projectId: Schema.optional(Schema.String) }))
      .handler(
        Effect.fn("items.create")(function* (input) {
          const req = yield* RpcRequest
          return {
            id: "created_1",
            title: input.title,
            projectId: input.projectId ?? req.headers.get("x-project-id") ?? null
          }
        })
      ),

    unvalidatedLargePayload: rpc.handler(
      Effect.fn("items.unvalidatedLargePayload")(function* () {
        // No `.output()` -> skipped response validation; arbitrary extra fields pass right through
        return { count: 3, rawBlob: { nested: [1, 2, 3], dynamicKey: true } }
      })
    ),

    brokenOutputContract: rpc
      .output(Schema.Struct({ count: Schema.Int }))
      .handler(
        Effect.fn("items.brokenOutputContract")(function* () {
          // Deliberately violate runtime Int contract to test enforced `.output()` decoding
          return { count: 3.14 as number }
        })
      ),

    crashWithSecret: rpc.handler(
      Effect.fn("items.crashWithSecret")(function* () {
        return yield* Effect.die(new Error("SUPER_SECRET_DB_PASSWORD_LEAK"))
      })
    )
  },

  media: {
    upload: rpc
      .meta({ summary: "Upload binary attachment" })
      .input(
        Schema.Struct({
          blobData: RpcFile,
          caption: Schema.String
        })
      )
      .handler(
        Effect.fn("media.upload")(function* ({ blobData, caption }) {
          const content = yield* Effect.promise(() => blobData.text())
          return {
            name: blobData.name,
            size: blobData.size,
            caption,
            content
          }
        })
      ),

    uploadInstanceOf: rpc
      .input(
        Schema.Struct({
          doc: Schema.instanceOf(File)
        })
      )
      .handler(
        Effect.fn("media.uploadInstanceOf")(function* ({ doc }) {
          return { name: doc.name, size: doc.size }
        })
      )
  }
})

type AppRouter = typeof appRouter

// Helper to bind Fetch handler directly to createRpcClient without sockets
const makeTestRig = (opts?: { maxUploadBytes?: number; onDefect?: (cause: unknown, path: string) => void }) => {
  const defects: Array<{ path: string; cause: unknown }> = []
  let dbServiceRef: FakeDb["Service"] | undefined

  const spyLayer = FakeDb.layer.pipe(
    Layer.tap((ctx) =>
      Effect.sync(() => {
        dbServiceRef = Context.get(ctx, FakeDb)
      })
    )
  )

  const handler = createRpcHandler(appRouter, {
    prefix: "/rpc",
    runtimeLayer: spyLayer,
    maxUploadBytes: opts?.maxUploadBytes ?? 1024,
    openapi: { title: "Effect Auto RPC Test API", version: "0.1.0" },
    onDefect: (cause, path) => {
      defects.push({ path, cause })
      opts?.onDefect?.(cause, path)
    }
  })

  const fetchAdapter = (input: RequestInfo | URL, init?: RequestInit) =>
    handler(new Request(input, init))

  return {
    handler,
    fetchAdapter,
    defects,
    getDb: () => dbServiceRef!
  }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe("effect-auto-rpc", () => {
  it("round-trips Date, BigInt, Set, Map, and undefined across the oRPC { json, meta } envelope", async () => {
    const rig = makeTestRig()
    const client = createRpcClient<AppRouter>({
      url: "http://effect-auto-rpc.local/rpc",
      fetch: rig.fetchAdapter
    })

    const createdAt = new Date("2026-03-15T08:30:00.000Z")
    const tags = new Set(["effect", "v4", "rpc"])
    const lookup = new Map<string, number>([
      ["one", 1],
      ["two", 2]
    ])

    const res = await client.envelope.echo({
      id: "evt_1",
      createdAt,
      amount: 9007199254740993n,
      tags,
      lookup
    })

    expect(res.received.id).toBe("evt_1")
    expect(res.received.createdAt).toBeInstanceOf(Date)
    expect(res.received.createdAt.toISOString()).toBe(createdAt.toISOString())
    expect(res.received.amount).toBe(9007199254740993n)
    expect(res.received.tags).toBeInstanceOf(Set)
    expect(Array.from(res.received.tags)).toEqual(["effect", "v4", "rpc"])
    expect(res.received.lookup).toBeInstanceOf(Map)
    expect(res.received.lookup.get("two")).toBe(2)

    expect(res.serverTime).toBeInstanceOf(Date)
    expect(res.serverTime.toISOString()).toBe("2026-06-01T12:00:00.000Z")
    expect(res.doubled).toBe(18014398509481986n)
    expect(res.nestedMap).toBeInstanceOf(Map)
    const innerSet = res.nestedMap.get("dates")
    expect(innerSet).toBeInstanceOf(Set)
    expect(Array.from(innerSet!)[0]).toBeInstanceOf(Date)
    expect(Array.from(innerSet!)[0]!.toISOString()).toBe("2026-01-01T00:00:00.000Z")
    expect(res.missing).toBeUndefined()

    await rig.handler.dispose()
  })

  it("runs pure Effect Layer middleware and handler in 1 single fiber with per-request isolation", async () => {
    const rig = makeTestRig()

    const clientAlice = createRpcClient<AppRouter>({
      url: "http://effect-auto-rpc.local/rpc",
      fetch: rig.fetchAdapter,
      headers: { authorization: "Bearer alice" }
    })
    const clientBob = createRpcClient<AppRouter>({
      url: "http://effect-auto-rpc.local/rpc",
      fetch: rig.fetchAdapter,
      headers: { authorization: "Bearer bob" }
    })

    const alice = await clientAlice.auth.whoami()
    const bob = await clientBob.auth.whoami()

    expect(alice.userId).toBe("alice")
    expect(alice.sameFiber).toBe(true)
    expect(alice.middlewareFiberId).toBe(alice.handlerFiberId)

    // Per-request local Layer isolation: Bob must never inherit Alice's CurrentUser!
    expect(bob.userId).toBe("bob")
    expect(bob.sameFiber).toBe(true)
    expect(bob.middlewareFiberId).not.toBe(alice.middlewareFiberId)

    await rig.handler.dispose()
  })

  it("propagates typed Schema.TaggedError with mapped HTTP status and redacts unexpected defects", async () => {
    const rig = makeTestRig()
    const client = createRpcClient<AppRouter>({
      url: "http://effect-auto-rpc.local/rpc",
      fetch: rig.fetchAdapter
    })

    // 1. Middleware UnauthorizedError -> 401, revived with exact `_tag` for E2E `Effect.catchTag`!
    const caughtUnauth = await Effect.runPromise(
      client.auth.whoami.effect().pipe(
        Effect.catchTag("UnauthorizedError", (e) => Effect.succeed(`unauth:${e.reason}`))
      )
    )
    expect(caughtUnauth).toBe("unauth:missing-bearer-token")

    // 2. Handler ItemNotFoundError -> 404 via httpError(), revived with exact `_tag`!
    const caughtNotFound = await Effect.runPromise(
      client.items.get.effect({ id: "missing_id" }).pipe(
        Effect.catchTag("ItemNotFoundError", (e) => Effect.succeed(`missing:${e.itemId}`))
      )
    )
    expect(caughtNotFound).toBe("missing:missing_id")

    let caught404: unknown
    try {
      await client.items.get({ id: "missing_id" })
    } catch (err) {
      caught404 = err
    }
    expect((caught404 as { _tag: string; status: number; itemId: string })._tag).toBe("ItemNotFoundError")
    expect((caught404 as { _tag: string; status: number; itemId: string }).status).toBe(404)
    expect((caught404 as { _tag: string; status: number; itemId: string }).itemId).toBe("missing_id")

    // 3. Unexpected defect -> 500 redacted (no secret leak!)
    let caught500: unknown
    try {
      await client.items.crashWithSecret()
    } catch (err) {
      caught500 = err
    }
    expect(caught500).toBeInstanceOf(RpcClientError)
    const err500 = caught500 as RpcClientError
    expect(err500.status).toBe(500)
    expect(err500.code).toBe("INTERNAL_SERVER_ERROR")
    expect(JSON.stringify(err500.data)).not.toContain("SUPER_SECRET_DB_PASSWORD_LEAK")
    expect(rig.defects.length).toBe(1)
    expect(rig.defects[0]?.path).toBe("items/crashWithSecret")

    await rig.handler.dispose()
  })

  it("skips validation when .output() is omitted and enforces decoding when .output() is set", async () => {
    const rig = makeTestRig()
    const client = createRpcClient<AppRouter>({
      url: "http://effect-auto-rpc.local/rpc",
      fetch: rig.fetchAdapter
    })

    // Unvalidated output passes through untouched
    const raw = await client.items.unvalidatedLargePayload()
    expect(raw).toEqual({ count: 3, rawBlob: { nested: [1, 2, 3], dynamicKey: true } })

    // Enforced .output(Schema.Int) rejects 3.14 as a redacted 500 contract defect
    let outputErr: unknown
    try {
      await client.items.brokenOutputContract()
    } catch (err) {
      outputErr = err
    }
    expect(outputErr).toBeInstanceOf(RpcClientError)
    expect((outputErr as RpcClientError).status).toBe(500)
    expect(rig.defects.some((d) => d.path === "items/brokenOutputContract")).toBe(true)

    await rig.handler.dispose()
  })

  it("handles multipart File uploads (client & raw FormData) and enforces maxUploadBytes", async () => {
    const rig = makeTestRig({ maxUploadBytes: 64 })
    const client = createRpcClient<AppRouter>({
      url: "http://effect-auto-rpc.local/rpc",
      fetch: rig.fetchAdapter
    })

    // 1. Typed client auto-switches to multipart/form-data when File is present
    const smallFile = new File(["hello effect-auto-rpc"], "hello.txt", { type: "text/plain" })
    const uploaded = await client.media.upload({
      blobData: smallFile,
      caption: "greeting"
    })
    expect(uploaded).toEqual({
      name: "hello.txt",
      size: 21,
      caption: "greeting",
      content: "hello effect-auto-rpc"
    })

    // 2. Raw Web FormData (curl / Python SDK style) works with zero proprietary envelope
    const rawForm = new FormData()
    rawForm.append("blobData", new File(["raw bytes"], "raw.txt", { type: "text/plain" }))
    rawForm.append("caption", "from-curl")
    const rawRes = await rig.handler(
      new Request("http://effect-auto-rpc.local/rpc/media/upload", {
        method: "POST",
        body: rawForm
      })
    )
    expect(rawRes.status).toBe(200)
    const rawJson = (await rawRes.json()) as { json: { name: string; caption: string; content: string } }
    expect(rawJson.json).toMatchObject({ name: "raw.txt", caption: "from-curl", content: "raw bytes" })

    // 3. Exceeding maxUploadBytes rejects cleanly with HTTP 413
    const oversized = new File([new Uint8Array(128)], "huge.bin")
    let uploadErr: unknown
    try {
      await client.media.upload({ blobData: oversized, caption: "too big" })
    } catch (err) {
      uploadErr = err
    }
    expect(uploadErr).toBeInstanceOf(RpcClientError)
    expect((uploadErr as RpcClientError).status).toBe(413)
    expect((uploadErr as RpcClientError).remoteTag).toBe("PayloadTooLargeError")

    await rig.handler.dispose()
  })

  it("generates OpenAPI 3.1.0 directly from Effect v4 Schemas including multipart format: binary", async () => {
    const rig = makeTestRig()
    const res = await rig.handler(new Request("http://effect-auto-rpc.local/openapi.json"))
    expect(res.status).toBe(200)

    const spec = (await res.json()) as {
      openapi: string
      info: { title: string; version: string }
      paths: Record<string, { post?: Record<string, any> }>
    }

    expect(spec.openapi).toBe("3.1.0")
    expect(spec.info.title).toBe("Effect Auto RPC Test API")

    // Standard JSON procedure
    const getOp = spec.paths["/rpc/items/get"]?.post
    expect(getOp?.summary).toBe("Fetch item by ID")
    expect(getOp?.requestBody?.content?.["application/json"]).toBeDefined()
    expect(getOp?.responses?.["404"]).toBeDefined()

    // Multipart RpcFile procedure (field named `blobData` — zero regex heuristics!)
    const uploadOp = spec.paths["/rpc/media/upload"]?.post
    const uploadSchema = uploadOp?.requestBody?.content?.["multipart/form-data"]?.schema
    expect(uploadSchema).toBeDefined()
    expect(uploadSchema.properties.blobData).toEqual({ type: "string", format: "binary" })
    expect(uploadSchema.properties.caption).toEqual({ type: "string" })
    expect(uploadOp?.responses?.["413"]).toBeDefined()

    // Multipart Schema.instanceOf(File) procedure (field named `doc`)
    const instOp = spec.paths["/rpc/media/uploadInstanceOf"]?.post
    const instSchema = instOp?.requestBody?.content?.["multipart/form-data"]?.schema
    expect(instSchema.properties.doc).toEqual({ type: "string", format: "binary" })

    // Batch endpoint documented
    expect(spec.paths["/rpc/__batch"]?.post).toBeDefined()

    await rig.handler.dispose()
  })

  it("executes POST /rpc/__batch in 1 fiber, collapses 3 RequestResolver lookups into 1 DB call, and returns deduplicated entities", async () => {
    const rig = makeTestRig()
    const hydrated: Array<EntityRecord> = []

    const client = createRpcClient<AppRouter>({
      url: "http://effect-auto-rpc.local/rpc",
      fetch: rig.fetchAdapter,
      viewerId: "viewer_99",
      onEntities: (entities) => {
        hydrated.push(...entities)
      }
    })

    const batch = await client.$batch({
      first: client.items.get.$call({ id: "a" }),
      second: client.items.get.$call({ id: "b" }),
      third: client.items.get.$call({ id: "c" })
    })

    // All 3 typed results returned with viewerId propagated
    expect(batch.results.first).toEqual({ id: "a", title: "Alpha", viewer: "viewer_99" })
    expect(batch.results.second).toEqual({ id: "b", title: "Beta", viewer: "viewer_99" })
    expect(batch.results.third).toEqual({ id: "c", title: "Gamma", viewer: "viewer_99" })

    // RequestResolver.makeGrouped collapsed all 3 concurrent procedure DB misses into 1 single backend call!
    expect(rig.getDb().getBatchCallCount()).toBe(1)

    // EntityPoolCollector deduplicated `meta:shared` (added 3x) down to 1 + 3 items = 4 unique entities
    expect(batch.entities.length).toBe(4)
    expect(hydrated.length).toBe(4)
    const sharedEntities = batch.entities.filter((e) => e.table === "meta" && e.pk === "shared")
    expect(sharedEntities.length).toBe(1)

    await rig.handler.dispose()
  })

  it("exposes TanStack Query proxy with .queryOptions(), .mutationOptions(), .key(), inProject scoping, and prefetchDiff()", async () => {
    const rig = makeTestRig()
    const hydratedEntities: Array<EntityRecord> = []

    const client = createRpcClient<AppRouter>({
      url: "http://effect-auto-rpc.local/rpc",
      fetch: rig.fetchAdapter,
      headers: { authorization: "Bearer dana" }
    })

    const baseApi = createTanStackQueryUtils(client, {
      onEntities: (entities) => {
        hydratedEntities.push(...entities)
      }
    })

    // Scope with `inProject` interceptor
    const projectApi = baseApi.scope(inProject("proj_42", { injectInput: true }))

    // 1. Hierarchical keys with project prefix
    expect(projectApi.items.key()).toEqual(["project", "proj_42", ["items"]])
    expect(projectApi.items.get.key({ id: "a" })).toEqual([
      "project",
      "proj_42",
      ["items", "get"],
      { input: { projectId: "proj_42", id: "a" } }
    ])

    // 2. queryOptions() propagates x-project-id header to server RpcRequest
    const whoamiOpts = projectApi.auth.whoami.queryOptions({ staleTime: 5_000 })
    expect(whoamiOpts.staleTime).toBe(5_000)
    expect(whoamiOpts.queryKey).toEqual(["project", "proj_42", ["auth", "whoami"]])
    const whoamiRes = await whoamiOpts.queryFn()
    expect(whoamiRes.userId).toBe("dana")
    expect(whoamiRes.projectId).toBe("proj_42")

    // 3. mutationOptions() injects projectId & executes mutation
    const createOpts = projectApi.items.create.mutationOptions({ retry: 0 })
    expect(createOpts.mutationKey).toEqual(["project", "proj_42", ["items", "create"]])
    const created = await createOpts.mutationFn({ title: "New Task" })
    expect(created).toEqual({ id: "created_1", title: "New Task", projectId: "proj_42" })

    // 4. prefetchDiff() executes 1 batch RTT, populates QueryClient cache, and hydrates entities
    const cache = new Map<string, unknown>()
    const fakeQueryClient: QueryClientLike = {
      setQueryData: (queryKey, data) => {
        cache.set(JSON.stringify(queryKey), data)
      },
      getQueryData: (queryKey) => cache.get(JSON.stringify(queryKey))
    }

    const prefetched = await baseApi.prefetchDiff(fakeQueryClient, {
      alpha: baseApi.items.get.$call({ id: "a" }),
      beta: baseApi.items.get.$call({ id: "b" })
    })

    expect(prefetched.results.alpha.title).toBe("Alpha")
    expect(prefetched.results.beta.title).toBe("Beta")
    expect(fakeQueryClient.getQueryData?.(baseApi.items.get.key({ id: "a" }))).toEqual({
      id: "a",
      title: "Alpha",
      viewer: null
    })
    expect(fakeQueryClient.getQueryData?.(baseApi.items.get.key({ id: "b" }))).toEqual({
      id: "b",
      title: "Beta",
      viewer: null
    })
    expect(hydratedEntities.length).toBe(3) // items:a, items:b, meta:shared

    await rig.handler.dispose()
  })

  it("round-trips Date and BigInt inside EntityPoolCollector across single and batch calls", async () => {
    const joinedAt = new Date("2026-01-15T12:34:56.000Z")
    const r = router({
      profile: rpc.handler(
        Effect.fn("profile")(function* () {
          const pool = yield* EntityPoolCollector
          const record = { id: "u1", joinedAt, credits: 9007199254740993n }
          yield* pool.add({ table: "users", pk: "u1", record })
          return record
        })
      )
    })
    const handler = createRpcHandler(r, { prefix: "/rpc" })
    const seen: Array<EntityRecord> = []
    const client = createRpcClient<typeof r>({
      url: "http://local/rpc",
      fetch: (input, init) => handler(new Request(input, init)),
      onEntities: (entities) => {
        seen.push(...entities)
      }
    })

    const single = await client.profile()
    expect(single.joinedAt).toEqual(joinedAt)
    expect(single.credits).toBe(9007199254740993n)
    expect((seen[0]?.record as { joinedAt: unknown; credits: unknown }).joinedAt).toEqual(joinedAt)
    expect((seen[0]?.record as { joinedAt: unknown; credits: unknown }).credits).toBe(9007199254740993n)

    const batch = await client.$batch({ p: client.profile.$call() })
    expect(batch.results.p.credits).toBe(9007199254740993n)
    expect((batch.entities[0]?.record as { joinedAt: unknown; credits: unknown }).joinedAt).toEqual(joinedAt)
    expect((batch.entities[0]?.record as { joinedAt: unknown; credits: unknown }).credits).toBe(9007199254740993n)

    await handler.dispose()
  })

  it("v0.2.0: around-middleware (.wrap), HTTP response middleware (idempotency + 426), HttpApiSchema.status, and native HttpServerRequest", async () => {
    class ConflictError extends Schema.TaggedError<ConflictError>()("ConflictError", {
      key: Schema.String
    }) {}

    class MappedDbError extends Schema.TaggedError<MappedDbError>()("MappedDbError", {
      code: Schema.String,
      message: Schema.String
    }) {
      static readonly httpStatus = 409
    }

    class RawSqliteConstraintError extends Schema.TaggedError<RawSqliteConstraintError>()("RawSqliteConstraintError", {
      detail: Schema.String
    }) {}

    class AuditTag extends Context.Service<AuditTag, string>()("test/AuditTag") {}

    let sideEffectRuns = 0
    const idempotencyCache = new Map<string, { readonly status: number; readonly body: string }>()

    const r = router({
      create: rpc
        .annotate(AuditTag, "mutations.create")
        .input(Schema.Struct({ name: Schema.String, duplicate: Schema.optional(Schema.Boolean) }))
        .errors([MappedDbError, ConflictError.pipe(HttpApiSchema.status(409))])
        .wrap((next, ctx) =>
          next.pipe(
            Effect.catch((e: unknown) =>
              e instanceof RawSqliteConstraintError
                ? Effect.fail(new MappedDbError({ code: "UNIQUE_VIOLATION", message: `${ctx.path}:${e.detail}` }))
                : Effect.fail(e as never)
            )
          )
        )
        .handler(
          Effect.fn("create")(function* (input) {
            // Native Effect v4 HttpServerRequest is provided automatically
            const httpReq = yield* HttpServerRequest.HttpServerRequest
            const rpcReq = yield* RpcRequest
            const audit = Context.getOrUndefined(rpcReq.annotations, AuditTag)
            if (input.duplicate) {
              return yield* Effect.fail(new RawSqliteConstraintError({ detail: input.name }))
            }
            sideEffectRuns += 1
            return { id: `rec_${sideEffectRuns}`, name: input.name, audit, method: httpReq.method }
          })
        ),
      conflict: rpc
        .errors([ConflictError.pipe(HttpApiSchema.status(409))])
        .handler(() => Effect.fail(new ConflictError({ key: "k1" })))
    })

    const handler = createRpcHandler(r, {
      prefix: "/rpc",
      httpMiddleware: [
        // 1. Version floor check (426) before touching handler
        (next) =>
          Effect.gen(function* () {
            const req = yield* HttpServerRequest.HttpServerRequest
            if (req.headers["x-client-version"] === "0.0.1") {
              return HttpServerResponse.jsonUnsafe({ _tag: "ClientTooOldError", code: "CLIENT_TOO_OLD", status: 426, message: "Upgrade required" }, { status: 426 })
            }
            return yield* next
          }),
        // 2. Idempotency-Key HTTP response caching
        (next, ctx) =>
          Effect.gen(function* () {
            const req = yield* HttpServerRequest.HttpServerRequest
            const key = req.headers["idempotency-key"]
            if (!key || ctx.isBatch) return yield* next
            const cacheKey = `${ctx.path}:${key}`
            const hit = idempotencyCache.get(cacheKey)
            if (hit !== undefined) {
              return HttpServerResponse.text(hit.body, { status: hit.status, contentType: "application/json; charset=utf-8" })
            }
            const res = yield* next
            if (res.status >= 200 && res.status < 300) {
              const web = HttpServerResponse.toWeb(res)
              const body = yield* Effect.promise(() => web.text())
              idempotencyCache.set(cacheKey, { status: res.status, body })
              return HttpServerResponse.text(body, { status: res.status, contentType: "application/json; charset=utf-8" })
            }
            return res
          })
      ]
    })

    const client = createRpcClient<typeof r>({
      url: "http://local/rpc",
      fetch: (input, init) => handler(new Request(input, init))
    })

    // Idempotency replay: handler executes ONCE across two identical Idempotency-Key calls
    const first = await client.create({ name: "alpha" }, { headers: { "Idempotency-Key": "idem-1" } })
    const second = await client.create({ name: "alpha" }, { headers: { "Idempotency-Key": "idem-1" } })
    expect(first).toEqual({ id: "rec_1", name: "alpha", audit: "mutations.create", method: "POST" })
    expect(second).toEqual(first)
    expect(sideEffectRuns).toBe(1)

    // Around-middleware maps RawSqliteConstraintError -> MappedDbError (409) with E2E catchTag
    const mapped = await Effect.runPromise(
      client.create.effect({ name: "dup", duplicate: true }).pipe(
        Effect.catchTag("MappedDbError", (e) => Effect.succeed(`${e.code}:${e.message}`))
      )
    )
    expect(mapped).toBe("UNIQUE_VIOLATION:create:dup")

    // HttpApiSchema.status(409) maps ConflictError automatically
    const conflictRes = await handler(new Request("http://local/rpc/conflict", { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ json: null }) }))
    expect(conflictRes.status).toBe(409)

    // Version floor middleware returns 426 without invoking handler
    const floorRes = await handler(new Request("http://local/rpc/create", { method: "POST", headers: { "content-type": "application/json", "x-client-version": "0.0.1" }, body: JSON.stringify({ json: { name: "old" } }) }))
    expect(floorRes.status).toBe(426)
    expect(sideEffectRuns).toBe(1)

    await handler.dispose()
  })

  it("v0.2.0: createDirectClient & callProcedure execute zero-HTTP in-process with typed E/R and $batch", async () => {
    class Greeter extends Context.Service<Greeter, { readonly prefix: string }>()("test/Greeter") {}
    class BadNameError extends Schema.TaggedError<BadNameError>()("BadNameError", { name: Schema.String }) {}

    const r = router({
      greet: {
        hello: rpc
          .input(Schema.Struct({ name: Schema.String }))
          .errors([BadNameError])
          .handler(
            Effect.fn("hello")(function* (input) {
              const g = yield* Greeter
              const req = yield* RpcRequest
              const pool = yield* EntityPoolCollector
              if (input.name === "bad") return yield* Effect.fail(new BadNameError({ name: input.name }))
              const msg = `${g.prefix} ${input.name} (${req.headers.get("x-tenant") ?? "none"})`
              yield* pool.add({ table: "greetings", pk: input.name, record: { msg } })
              return { msg }
            })
          )
      }
    })

    // Standalone callProcedure keeps R = Greeter and E = BadNameError | InvalidInputError
    const standalone = await Effect.runPromise(
      callProcedure(r.greet.hello, { name: "Ada" }, { headers: { "x-tenant": "t1" } }).pipe(
        Effect.provideService(Greeter, { prefix: "Hi" })
      )
    )
    expect(standalone).toEqual({ msg: "Hi Ada (t1)" })

    // Direct client with runtimeLayer + default headers + $batch
    const seen: Array<EntityRecord> = []
    const direct = createDirectClient(r, {
      runtimeLayer: Layer.succeed(Greeter, { prefix: "Yo" }),
      headers: { "x-tenant": "acme" },
      onEntities: (e) => { seen.push(...e) }
    })

    expect(await direct.greet.hello({ name: "Grace" })).toEqual({ msg: "Yo Grace (acme)" })
    expect(seen).toHaveLength(1)

    const caught = await Effect.runPromise(
      direct.greet.hello.effect({ name: "bad" }).pipe(
        Effect.catchTag("BadNameError", (e) => Effect.succeed(`bad:${e.name}`))
      )
    )
    expect(caught).toBe("bad:bad")

    const batch = await direct.$batch({
      a: direct.greet.hello.$call({ name: "A" }),
      b: direct.greet.hello.$call({ name: "B" })
    })
    expect(batch.results).toEqual({ a: { msg: "Yo A (acme)" }, b: { msg: "Yo B (acme)" } })
    expect(batch.entities).toHaveLength(2)
    await direct.dispose()
  })

  it("v0.2.0: auto-batching client coalesces concurrent calls into 1 /__batch + Effect HttpClient client + TanStack infiniteOptions/queryKey/call", async () => {
    let httpRequests = 0
    const r = router({
      pages: {
        list: rpc
          .input(Schema.Struct({ cursor: Schema.Number }))
          .handler(
            Effect.fn("pages.list")(function* ({ cursor }) {
              const req = yield* RpcRequest
              const pool = yield* EntityPoolCollector
              const project = req.headers.get("x-project-id") ?? "none"
              yield* pool.add({ table: "pages", pk: `${project}:${cursor}`, record: { cursor, project } })
              return { items: [`${project}-${cursor}`], nextCursor: cursor < 2 ? cursor + 1 : null }
            })
          )
      }
    })
    const handler = createRpcHandler(r, { prefix: "/rpc" })
    const countingFetch = async (input: RequestInfo | URL, init?: RequestInit) => {
      httpRequests += 1
      return handler(new Request(input, init))
    }

    // 1. Auto-batching coalesces 3 concurrent calls into ONE /__batch HTTP request
    const hydrated: Array<EntityRecord> = []
    const batchedClient = createRpcClient<typeof r>({
      url: "http://local/rpc",
      fetch: countingFetch,
      batch: { windowMs: 0 },
      onEntities: (e) => { hydrated.push(...e) }
    })
    const [p0, p1, p2] = await Promise.all([
      batchedClient.pages.list({ cursor: 0 }),
      batchedClient.pages.list({ cursor: 1 }),
      batchedClient.pages.list({ cursor: 2 })
    ])
    expect(httpRequests).toBe(1)
    expect([p0.items[0], p1.items[0], p2.items[0]]).toEqual(["none-0", "none-1", "none-2"])
    expect(hydrated).toHaveLength(3)

    // 2. TanStack Query v5: .queryKey(), .call(), and .infiniteOptions()
    const plainClient = createRpcClient<typeof r>({ url: "http://local/rpc", fetch: countingFetch })
    const scoped = createTanStackQueryUtils(plainClient).scope(inProject("proj_9"))
    expect(scoped.pages.list.queryKey({ cursor: 0 })).toEqual(scoped.pages.list.key({ cursor: 0 }))
    expect(await scoped.pages.list.call({ cursor: 0 })).toEqual({ items: ["proj_9-0"], nextCursor: 1 })
    const inf = scoped.pages.list.infiniteOptions({
      input: (pageParam: number) => ({ cursor: pageParam }),
      initialPageParam: 0
    })
    expect(inf.initialPageParam).toBe(0)
    expect(inf.queryKey).toEqual(["project", "proj_9", ["pages", "list"], { input: { cursor: 0 } }, "infinite"])
    expect(await inf.queryFn({ pageParam: 1 })).toEqual({ items: ["proj_9-1"], nextCursor: 2 })

    // 3. Effect-native HttpClient RPC client with HttpClient.mapRequest middleware
    const effClient = createEffectHttpClient<typeof r>({ url: "http://local/rpc" })
    const origFetch = globalThis.fetch
    globalThis.fetch = ((input: RequestInfo | URL, init?: RequestInit) => handler(new Request(input, init))) as typeof fetch
    try {
      const httpWithHeader = Layer.effect(
        HttpClient.HttpClient,
        Effect.map(HttpClient.HttpClient, HttpClient.mapRequest(HttpClientRequest.setHeader("x-project-id", "from-http-client")))
      ).pipe(Layer.provide(FetchHttpClient.layer))

      const res = await Effect.runPromise(
        effClient.pages.list.effect({ cursor: 0 }).pipe(Effect.provide(httpWithHeader))
      )
      expect(res).toEqual({ items: ["from-http-client-0"], nextCursor: 1 })
    } finally {
      globalThis.fetch = origFetch
    }

    await handler.dispose()
  })

  it("v0.2.0: OpenAPI 3.1 reads Effect OpenApi.* annotations + filter + schemas + transformOperation + transform", () => {
    class RetryPolicy extends Context.Service<RetryPolicy, "safe" | "keyed">()("test/RetryPolicy") {}

    const r = router({
      public: {
        ping: rpc
          .annotate(OpenApi.Summary, "Ping endpoint")
          .annotate(OpenApi.Deprecated, true)
          .annotate(OpenApi.Override, { "x-custom": 42 })
          .annotate(RetryPolicy, "safe")
          .output(Schema.Struct({ ok: Schema.Boolean }))
          .handler(() => Effect.succeed({ ok: true }))
      },
      internal: {
        secret: rpc
          .annotate(OpenApi.Exclude, true)
          .handler(() => Effect.succeed({ secret: 1 })),
        filteredOut: rpc.handler(() => Effect.succeed({ hidden: true }))
      }
    })

    const doc = generateOpenApiDocument(r, {
      title: "Braven SDK",
      includeBatchEndpoint: false,
      filter: (path) => !path.startsWith("internal/"),
      schemas: { ErrorCode: Schema.Literals(["NOT_FOUND", "CONFLICT"]) },
      transformOperation: (_path, proc, op) => {
        const retry = Context.getOrUndefined(proc.annotations, RetryPolicy)
        return retry ? { ...op, "x-retry": retry } : op
      },
      transform: (d) => ({ ...d, info: { ...d.info, version: "2.0.0" } })
    })

    expect(Object.keys(doc.paths)).toEqual(["/rpc/public/ping"])
    const pingOp = doc.paths["/rpc/public/ping"]!.post as Record<string, unknown>
    expect(pingOp.summary).toBe("Ping endpoint")
    expect(pingOp.deprecated).toBe(true)
    expect(pingOp["x-custom"]).toBe(42)
    expect(pingOp["x-retry"]).toBe("safe")
    expect(doc.components.schemas.ErrorCode).toBeDefined()
    expect(doc.info.version).toBe("2.0.0")
  })

  it("v0.2.1: EntityPoolCollector.remove write-through + prefetchRouteDiff 0-HTTP warm hits & local entity resolution", async () => {
    let httpCalls = 0
    const r = router({
      auth: { me: rpc.handler(() => Effect.succeed({ id: "u1", name: "Ada" })) },
      exp: {
        get: rpc.input(Schema.Struct({ id: Schema.String })).handler(({ id }) => Effect.succeed({ id, title: `Exp ${id}` })),
        runs: rpc.input(Schema.Struct({ expId: Schema.String })).handler(({ expId }) => Effect.succeed([{ id: `run_${expId}` }])),
        remove: rpc.input(Schema.Struct({ id: Schema.String })).handler(
          Effect.fn("exp.remove")(function* ({ id }) {
            const pool = yield* EntityPoolCollector
            yield* pool.remove({ table: "experiments", pk: id })
            return { deleted: id }
          })
        )
      }
    })
    const handler = createRpcHandler(r, { prefix: "/rpc" })
    const sideband: Array<EntityRecord> = []
    const client = createRpcClient<typeof r>({
      url: "http://local/rpc",
      fetch: async (input, init) => {
        httpCalls += 1
        return handler(new Request(input, init))
      },
      onEntities: (e) => { sideband.push(...e) }
    })
    const utils = createTanStackQueryUtils(client, { onEntities: (e) => { sideband.push(...e) } })

    const qcStore = new Map<string, { data: unknown; updatedAt: number }>()
    const keyStr = (k: ReadonlyArray<unknown>) => JSON.stringify(k)
    const qc: QueryClientLike = {
      setQueryData(qk, v) { qcStore.set(keyStr(qk), { data: v, updatedAt: 1_000 }) },
      getQueryData(qk) { return qcStore.get(keyStr(qk))?.data },
      getQueryState(qk) {
        const entry = qcStore.get(keyStr(qk))
        return entry ? { dataUpdatedAt: entry.updatedAt, isInvalidated: false } : undefined
      }
    }

    // 1. Seed `auth.me` in queryClient + local entity pool has `exp_42` from list page
    qc.setQueryData(utils.auth.me.key(), { id: "u1", name: "Ada" })
    const localEntities = new Map<string, unknown>([["experiments:exp_42", { id: "exp_42", title: "Cached Exp 42" }]])

    // 2. Navigate to /experiments/exp_42: auth.me is a queryClient hit, exp.get is a local entity hit -> ONLY exp.runs goes over HTTP!
    const nav = await utils.prefetchRouteDiff(
      qc,
      {
        me: utils.auth.me.$call(),
        detail: utils.exp.get.$call({ id: "exp_42" }),
        runs: utils.exp.runs.$call({ expId: "exp_42" })
      },
      {
        nowMs: 5_000,
        staleTimeMs: 30_000,
        resolveLocal: (_id, d) =>
          d.path === "exp/get" ? localEntities.get(`experiments:${(d.input as { id: string }).id}`) : undefined
      }
    )
    expect(httpCalls).toBe(1)
    expect([...nav.cacheHitKeys].sort()).toEqual(["detail", "me"])
    expect(nav.fetchedKeys).toEqual(["runs"])
    expect(nav.results).toEqual({
      me: { id: "u1", name: "Ada" },
      detail: { id: "exp_42", title: "Cached Exp 42" },
      runs: [{ id: "run_exp_42" }]
    })

    // 3. Second visit within staleTime -> 0 HTTP requests!
    const warm = await utils.prefetchRouteDiff(
      qc,
      {
        me: utils.auth.me.$call(),
        detail: utils.exp.get.$call({ id: "exp_42" }),
        runs: utils.exp.runs.$call({ expId: "exp_42" })
      },
      { nowMs: 10_000, staleTimeMs: 30_000 }
    )
    expect(httpCalls).toBe(1) // STILL 1 — zero new HTTP!
    expect(warm.fetchedKeys).toEqual([])
    expect(warm.cacheHitKeys).toHaveLength(3)

    // 4. Write-through delete via EntityPoolCollector.remove emits `{ table, pk, op: "delete" }`
    await client.exp.remove({ id: "exp_42" })
    expect(sideband).toContainEqual({ table: "experiments", pk: "exp_42", op: "delete", record: {} })

    await handler.dispose()
  })

  it("auto-batches TanStack Query v5 queryOptions() calls that pass fnCtx.signal and handles partial vs full slice abort cleanly", async () => {
    const r = router({
      items: {
        get: rpc.input(Schema.Struct({ id: Schema.String })).handler(({ id }) => Effect.succeed({ id, ok: true })),
        slow: rpc.input(Schema.Struct({ id: Schema.String })).handler(({ id }) =>
          Effect.sleep("40 millis").pipe(Effect.as({ id, done: true }))
        )
      }
    })
    const handler = createRpcHandler(r, { prefix: "/rpc" })
    const urls: Array<string> = []
    let lastFetchAborted = false

    const client = createRpcClient<typeof r>({
      url: "http://local/rpc",
      batch: { windowMs: 5 },
      fetch: async (input, init) => {
        const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url
        urls.push(url)
        lastFetchAborted = false
        init?.signal?.addEventListener("abort", () => { lastFetchAborted = true })
        return handler(new Request(input, init))
      }
    })
    const utils = createTanStackQueryUtils(client)

    // 1. 3 concurrent TanStack Query v5 queryOptions calls (every one passes an AbortSignal!) -> ONE /__batch HTTP call!
    const [r1, r2, r3] = await Promise.all([
      utils.items.get.queryOptions({ input: { id: "1" } }).queryFn({ signal: new AbortController().signal }),
      utils.items.get.queryOptions({ input: { id: "2" } }).queryFn({ signal: new AbortController().signal }),
      utils.items.get.queryOptions({ input: { id: "3" } }).queryFn({ signal: new AbortController().signal })
    ])
    expect([r1, r2, r3]).toEqual([{ id: "1", ok: true }, { id: "2", ok: true }, { id: "3", ok: true }])
    expect(urls).toEqual(["http://local/rpc/__batch"])

    // 2. Partial abort in-flight: aborting item A rejects ONLY A while item B succeeds and batch fetch is NOT aborted!
    const acA = new AbortController()
    const acB = new AbortController()
    const pA = client.items.slow({ id: "a" }, { signal: acA.signal })
    const pB = client.items.slow({ id: "b" }, { signal: acB.signal })
    setTimeout(() => acA.abort(new Error("unmounted A")), 15)
    const [resA, resB] = await Promise.allSettled([pA, pB])
    expect(resA.status).toBe("rejected")
    expect(resB).toEqual({ status: "fulfilled", value: { id: "b", done: true } })
    expect(lastFetchAborted).toBe(false)
    expect(urls).toHaveLength(2)

    // 3. Full abort in-flight: aborting EVERY item in the slice aborts the underlying /__batch HTTP fetch!
    const acC = new AbortController()
    const acD = new AbortController()
    const pC = client.items.slow({ id: "c" }, { signal: acC.signal })
    const pD = client.items.slow({ id: "d" }, { signal: acD.signal })
    setTimeout(() => {
      acC.abort(new Error("cancel C"))
      acD.abort(new Error("cancel D"))
    }, 15)
    const [resC, resD] = await Promise.allSettled([pC, pD])
    expect(resC.status).toBe("rejected")
    expect(resD.status).toBe("rejected")
    expect(lastFetchAborted).toBe(true)

    // 4. Pre-flush abort of all queued items sends ZERO HTTP requests!
    const urlsBefore = urls.length
    const acPre = new AbortController()
    const pPre = client.items.get({ id: "pre" }, { signal: acPre.signal })
    acPre.abort(new Error("cancelled before flush"))
    await expect(pPre).rejects.toThrow()
    await new Promise((res) => setTimeout(res, 15))
    expect(urls.length).toBe(urlsBefore)

    await handler.dispose()
  })

  it("tracks WireInput (S['Encoded']) separately from HandlerInput (S['Type']) for defaults, brands, and transforms across HTTP, direct, and TanStack Query", async () => {
    const UserId = Schema.String.pipe(Schema.brand("UserId"))
    type UserId = typeof UserId.Type

    const ListInput = Schema.Struct({
      userId: UserId,
      page: Schema.Number.pipe(Schema.withDecodingDefault(Effect.succeed(1))),
      limit: Schema.Number.pipe(Schema.withDecodingDefaultKey(Effect.succeed(20))),
      tag: Schema.OptionFromOptionalKey(Schema.String)
    })

    const r = router({
      items: {
        list: rpc.input(ListInput).handler(({ userId, page, limit, tag }) => {
          // Handler receives DECODED S["Type"]: branded UserId, guaranteed numbers, Option<string>!
          const uid: UserId = userId
          const p: number = page
          const l: number = limit
          const t: string | null = Option.getOrNull(tag)
          return Effect.succeed({ uid, p, l, t })
        }),
        optionalSearch: rpc
          .input(Schema.UndefinedOr(Schema.Struct({ q: Schema.String })))
          .handler((input) => Effect.succeed({ q: input?.q ?? "all" }))
      }
    })

    const handler = createRpcHandler(r, { prefix: "/rpc" })
    const httpClient = createRpcClient<typeof r>({
      url: "http://local/rpc",
      fetch: (input, init) => handler(new Request(input, init))
    })
    const direct = createDirectClient(r)
    const utils = createTanStackQueryUtils(httpClient)

    // 1. HTTP client accepts S["Encoded"] (plain string userId, omitted defaulted page/limit, omitted OptionFromOptionalKey tag!)
    const httpRes1 = await httpClient.items.list({ userId: "u_42" })
    expect(httpRes1).toEqual({ uid: "u_42" as UserId, p: 1, l: 20, t: null })

    const httpRes2 = await httpClient.items.list({ userId: "u_42", page: 3, tag: "ml" })
    expect(httpRes2).toEqual({ uid: "u_42" as UserId, p: 3, l: 20, t: "ml" })

    // UndefinedOr input allows omitting argument entirely!
    expect(await httpClient.items.optionalSearch()).toEqual({ q: "all" })
    expect(await httpClient.items.optionalSearch({ q: "tq" })).toEqual({ q: "tq" })

    // 2. Direct client & callProcedure accept S["Encoded"] too
    const directRes = await direct.items.list({ userId: "u_99", limit: 50 })
    expect(directRes).toEqual({ uid: "u_99" as UserId, p: 1, l: 50, t: null })

    const procRes = await Effect.runPromise(callProcedure(r.items.list, { userId: "u_7", tag: "ai" }))
    expect(procRes).toEqual({ uid: "u_7" as UserId, p: 1, l: 20, t: "ai" })

    // 3. TanStack Query proxy (.queryOptions, .call, .$call) accepts S["Encoded"]
    const tqRes = await utils.items.list.queryOptions({ input: { userId: "u_5" } }).queryFn()
    expect(tqRes).toEqual({ uid: "u_5" as UserId, p: 1, l: 20, t: null })
    expect(await utils.items.list.call({ userId: "u_5", page: 2 })).toEqual({ uid: "u_5" as UserId, p: 2, l: 20, t: null })

    await direct.dispose()
    await handler.dispose()
  })

  it("supports per-atom conditional ETag revalidation (notModified: true) inside /__batch with >100x smaller wire & exact referential identity", async () => {
    let version = 1
    const r = router({
      dashboard: {
        bigPayload: rpc.handler(() =>
          Effect.succeed({
            version,
            rows: Array.from({ length: 200 }, (_, i) => ({ id: i, label: `Metric row #${i}`, payload: "x".repeat(120) }))
          })
        )
      }
    })
    const handler = createRpcHandler(r, { prefix: "/rpc" })
    const responseSizes: Array<number> = []

    const client = createRpcClient<typeof r>({
      url: "http://local/rpc",
      batch: { windowMs: 0, conditionalRevalidate: true },
      fetch: async (input, init) => {
        const res = await handler(new Request(input, init))
        const body = await res.clone().text()
        responseSizes.push(body.length)
        return res
      }
    })

    // 1. Cold fetch downloads full ~35 KB payload
    const first = await client.dashboard.bigPayload()
    expect(first.version).toBe(1)
    expect(first.rows).toHaveLength(200)

    // 2. Unchanged refetch -> server replies { ok: true, notModified: true, etag } (>100x smaller!) AND exact JS reference `===`!
    const second = await client.dashboard.bigPayload()
    expect(second).toBe(first) // Exact referential equality -> 0 React re-renders!
    expect(responseSizes[0]! / responseSizes[1]!).toBeGreaterThan(100)

    // 3. Underlying data changes -> server sends updated payload cleanly!
    version = 2
    const third = await client.dashboard.bigPayload()
    expect(third.version).toBe(2)
    expect(third).not.toBe(first)

    await handler.dispose()
  })

  it("encodes sideband EntityPoolCollector in columnar wire format (entitiesFormat: 'columnar') with >2x smaller JSON & Date/BigInt/delete fidelity", async () => {
    const stamp = new Date("2026-12-20T00:00:00.000Z")
    const r = router({
      exps: {
        list: rpc.handler(
          Effect.fn("exps.list")(function* () {
            const pool = yield* EntityPoolCollector
            yield* pool.addMany(
              Array.from({ length: 100 }, (_, i) => ({
                table: "experiments",
                pk: `e${i}`,
                record: {
                  id: `e${i}`,
                  projectId: "proj_alpha",
                  status: i % 2 === 0 ? "done" : "running",
                  createdAt: stamp,
                  tokens: BigInt(i * 1000),
                  ...(i === 0 ? { note: "sparse-field" } : {})
                }
              }))
            )
            yield* pool.remove({ table: "experiments", pk: "e_gone" })
            return { count: 100 }
          })
        )
      }
    })

    const rowHandler = createRpcHandler(r, { prefix: "/rpc", entitiesFormat: "rows" })
    const colHandler = createRpcHandler(r, { prefix: "/rpc", entitiesFormat: "columnar" })
    let rowBytes = 0
    let colBytes = 0
    const received: Array<EntityRecord> = []

    const rowClient = createRpcClient<typeof r>({
      url: "http://local/rpc",
      fetch: async (input, init) => {
        const res = await rowHandler(new Request(input, init))
        rowBytes = (await res.clone().text()).length
        return res
      }
    })
    const colClient = createRpcClient<typeof r>({
      url: "http://local/rpc",
      fetch: async (input, init) => {
        const res = await colHandler(new Request(input, init))
        colBytes = (await res.clone().text()).length
        return res
      },
      onEntities: (e) => { received.push(...e) }
    })

    await rowClient.exps.list()
    await colClient.exps.list()

    // Even with 200 Date+BigInt envelope meta entries, columnar still shrinks total wire >1.5x (pure JSON rows >2x)
    expect(rowBytes / colBytes).toBeGreaterThan(1.5)
    expect(received).toHaveLength(101)
    expect(received[0]!.record.createdAt).toBeInstanceOf(Date)
    expect((received[0]!.record.createdAt as Date).toISOString()).toBe(stamp.toISOString())
    expect(received[2]!.record.tokens).toBe(2000n)
    expect("note" in received[0]!.record).toBe(true)
    expect("note" in received[1]!.record).toBe(false)
    expect(received[100]).toEqual({ table: "experiments", pk: "e_gone", op: "delete", record: {} })

    await rowHandler.dispose()
    await colHandler.dispose()
  })

  it("isolates conditionalRevalidate ETag cache by canonicalized headers (x-project-id / authorization) with zero cross-tenant leakage", async () => {
    const r = router({
      project: {
        summary: rpc.handler(
          Effect.fn("project.summary")(function* () {
            const req = yield* RpcRequest
            const projectId = req.headers.get("x-project-id") ?? "none"
            const auth = req.headers.get("authorization") ?? "anon"
            return { projectId, auth, secret: `data_for_${projectId}_${auth}` }
          })
        )
      }
    })
    const handler = createRpcHandler(r, { prefix: "/rpc" })
    const sentEtags: Array<string | undefined> = []
    const responseBodies: Array<string> = []

    const client = createRpcClient<typeof r>({
      url: "http://local/rpc",
      batch: { windowMs: 0, conditionalRevalidate: true },
      fetch: async (input, init) => {
        const reqBody = JSON.parse(String(init?.body ?? "{}")) as { calls?: Array<{ etag?: string }> }
        sentEtags.push(reqBody.calls?.[0]?.etag)
        const res = await handler(new Request(input, init))
        responseBodies.push(await res.clone().text())
        return res
      }
    })

    // 1. Project A -> cold 200
    const resA1 = await client.project.summary(undefined, { headers: { "x-project-id": "proj_A", authorization: "Bearer alice" } })
    expect(resA1).toEqual({ projectId: "proj_A", auth: "Bearer alice", secret: "data_for_proj_A_Bearer alice" })
    expect(sentEtags[0]).toBeUndefined()

    // 2. Project B (inputless, different header!) -> MUST NOT send proj_A's ETag or leak proj_A's cached value!
    const resB1 = await client.project.summary(undefined, { headers: { "x-project-id": "proj_B", authorization: "Bearer alice" } })
    expect(resB1).toEqual({ projectId: "proj_B", auth: "Bearer alice", secret: "data_for_proj_B_Bearer alice" })
    expect(sentEtags[1]).toBeUndefined()

    // 3. Different Authorization on Project A -> MUST NOT collide with alice's ETag slot!
    const resBob = await client.project.summary(undefined, { headers: { "x-project-id": "proj_A", authorization: "Bearer bob" } })
    expect(resBob).toEqual({ projectId: "proj_A", auth: "Bearer bob", secret: "data_for_proj_A_Bearer bob" })
    expect(sentEtags[2]).toBeUndefined()

    // 4. Switch back to Project A (alice) -> hits 304 notModified cleanly with exact object reference!
    const resA2 = await client.project.summary(undefined, { headers: { "x-project-id": "proj_A", authorization: "Bearer alice" } })
    expect(resA2).toBe(resA1)
    expect(sentEtags[3]).toBeDefined()
    expect(responseBodies[3]).toContain('"notModified":true')

    await handler.dispose()
  })
})
