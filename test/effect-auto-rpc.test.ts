import { describe, expect, it } from "bun:test"
import { Context, Effect, Exit, Fiber, Layer, Option, Request as EffectRequest, RequestResolver, Schema } from "effect"
import {
  EntityPoolCollector,
  RpcClientError,
  RpcFile,
  RpcRequest,
  createRpcClient,
  createRpcHandler,
  createTanStackQueryUtils,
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

    // 1. Middleware UnauthorizedError -> 401
    const unauthExit = await Effect.runPromiseExit(client.auth.whoami.effect())
    expect(Exit.isFailure(unauthExit)).toBe(true)
    if (Exit.isFailure(unauthExit)) {
      const err = unauthExit.cause.reasons[0]
      expect(err?._tag).toBe("Fail")
      if (err?._tag === "Fail") {
        expect(err.error).toBeInstanceOf(RpcClientError)
        expect(err.error.status).toBe(401)
        expect(err.error.remoteTag).toBe("UnauthorizedError")
        expect((err.error.data as { reason: string }).reason).toBe("missing-bearer-token")
      }
    }

    // 2. Handler ItemNotFoundError -> 404 via httpError()
    let caught404: unknown
    try {
      await client.items.get({ id: "missing_id" })
    } catch (err) {
      caught404 = err
    }
    expect(caught404).toBeInstanceOf(RpcClientError)
    const err404 = caught404 as RpcClientError
    expect(err404.status).toBe(404)
    expect(err404.remoteTag).toBe("ItemNotFoundError")
    expect((err404.data as { itemId: string }).itemId).toBe("missing_id")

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
})
