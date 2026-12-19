import { Context, Effect, Layer, Schema } from "effect"
import {
  EntityPoolCollector,
  RpcRequest,
  createRpcClient,
  createRpcHandler,
  createTanStackQueryUtils,
  inProject,
  router,
  rpc
} from "../src/index.ts"

// 1. Define services & typed domain errors
class CurrentUser extends Context.Service<CurrentUser, { readonly id: string; readonly name: string }>()(
  "example/CurrentUser"
) {}

class UnauthorizedError extends Schema.TaggedError<UnauthorizedError>()("UnauthorizedError", {
  reason: Schema.String
}) {
  static readonly httpStatus = 401
}

// 2. Pure Effect Layer middleware (executes in the same fiber as the handler)
const authMiddleware = Layer.effect(
  CurrentUser,
  Effect.gen(function* () {
    const req = yield* RpcRequest
    const header = req.headers.get("authorization")
    if (!header?.startsWith("Bearer ")) {
      return yield* new UnauthorizedError({ reason: "Missing bearer token" })
    }
    const id = header.slice(7)
    return { id, name: `User ${id}` }
  })
)

const authed = rpc.use(authMiddleware).errors([UnauthorizedError])

// 3. Define a typed router
export const appRouter = router({
  users: {
    me: authed.handler(
      Effect.fn("users.me")(function* () {
        const user = yield* CurrentUser
        const pool = yield* EntityPoolCollector
        const record = { id: user.id, name: user.name, joinedAt: new Date(), credits: 100n }
        yield* pool.add({ table: "users", pk: user.id, record })
        return record
      })
    )
  },
  tasks: {
    list: authed
      .input(Schema.Struct({ projectId: Schema.String }))
      .handler(
        Effect.fn("tasks.list")(function* ({ projectId }) {
          const user = yield* CurrentUser
          return [
            { id: "t1", projectId, owner: user.id, title: "Ship effect-auto-rpc", done: true },
            { id: "t2", projectId, owner: user.id, title: "Delete glue code", done: false }
          ]
        })
      )
  }
})

export type AppRouter = typeof appRouter

// 4. Create Web-Standard Fetch handler (works in Bun, Node, Cloudflare Workers, Hono, etc.)
const handler = createRpcHandler(appRouter, {
  prefix: "/rpc",
  openapi: { title: "Example API", version: "0.1.0" }
})

// 5. Create typed client (in production, pass your server URL and default global fetch)
const hydrated: Array<{ table: string; pk: string | number }> = []
const client = createRpcClient<AppRouter>({
  url: "http://local/rpc",
  fetch: (input, init) => handler(new Request(input, init)),
  headers: () => ({ authorization: "Bearer u_42" }),
  onEntities: (entities) => {
    for (const e of entities) hydrated.push({ table: e.table, pk: e.pk })
  }
})

// Single call (Date & BigInt survive the wire losslessly)
const me = await client.users.me()
console.log("users.me:", {
  id: me.id,
  joinedAtIsDate: me.joinedAt instanceof Date,
  credits: me.credits.toString()
})

// 1-fiber batch call (1 HTTP POST /rpc/__batch -> both procedures run concurrently in 1 Effect fiber)
const batch = await client.$batch({
  me: client.users.me.$call(),
  tasks: client.tasks.list.$call({ projectId: "proj_1" })
})
console.log("batch tasks:", batch.results.tasks.length, "hydrated entities:", hydrated.length)

// TanStack Query v5 proxy with project-scoped keys & headers
const api = createTanStackQueryUtils(client, { interceptors: [inProject("proj_1")] })
const opts = api.tasks.list.queryOptions({ input: { projectId: "proj_1" }, staleTime: 30_000 })
console.log("tanstack queryKey:", JSON.stringify(opts.queryKey))

// Auto-generated OpenAPI 3.1 schema
const spec = (await (await handler(new Request("http://local/rpc/openapi.json"))).json()) as {
  openapi: string
  paths: Record<string, unknown>
}
console.log("openapi:", spec.openapi, "paths:", Object.keys(spec.paths))
