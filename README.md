# effect-auto-rpc

A tiny, **Effect v4-native RPC framework** (~1,000 LOC, pure Web Standard Fetch API, zero `@orpc/*` dependencies, `effect` as its sole peer dependency).
(I just wanted to go full Effect, sorry oRPC!)

Not using Effect? I recommend https://orpc.dev/ it's so good.

Designed for zero-friction Effect v4 backends and smooth oRPC migration:

- **1 Effect fiber per HTTP request** — middleware is just an Effect `Layer` (no `runPromise` ping-pong).
- **oRPC-compatible `{ json, meta }` wire envelope** — `Date`, `BigInt`, `Set`, `Map`, `RegExp`, and `undefined` survive JSON losslessly.
- **1-fiber `$batch()` & entity-pool hydration** — fan out multiple procedures in one `POST /rpc/__batch` request and return deduplicated `{ table, pk, record }[]` alongside results.
- **Native multipart `File` uploads** — use `RpcFile` in `Schema.Struct(...)` with `maxUploadBytes` enforcement.
- **OpenAPI 3.1.0 out of the box** — derived directly from Effect v4 Schemas at `GET /rpc/openapi.json`.
- **Drop-in TanStack Query v5 proxy** — `.queryOptions()`, `.mutationOptions()`, `.key()`, composable interceptors (`inProject`), and `prefetchDiff()`.

## Install

```bash
npm install effect-auto-rpc effect
# or
bun add effect-auto-rpc effect
```

Requires `effect@^4.0.5`.

## Usage

### 1. Define a router & Fetch handler (server)

```ts
import { Context, Effect, Layer, Schema } from "effect"
import { EntityPoolCollector, RpcRequest, createRpcHandler, router, rpc } from "effect-auto-rpc"

class CurrentUser extends Context.Service<CurrentUser, { readonly id: string }>()("app/CurrentUser") {}

class UnauthorizedError extends Schema.TaggedError<UnauthorizedError>()("UnauthorizedError", {
  reason: Schema.String
}) {
  static readonly httpStatus = 401
}

const authMiddleware = Layer.effect(
  CurrentUser,
  Effect.gen(function* () {
    const req = yield* RpcRequest
    const header = req.headers.get("authorization")
    if (!header?.startsWith("Bearer ")) {
      return yield* new UnauthorizedError({ reason: "Missing bearer token" })
    }
    return { id: header.slice(7) }
  })
)

const authed = rpc.use(authMiddleware).errors([UnauthorizedError])

export const appRouter = router({
  users: {
    me: authed.handler(
      Effect.fn("users.me")(function* () {
        const user = yield* CurrentUser
        const pool = yield* EntityPoolCollector
        const record = { id: user.id, joinedAt: new Date(), credits: 100n }
        yield* pool.add({ table: "users", pk: user.id, record })
        return record
      })
    )
  },
  tasks: {
    list: authed
      .input(Schema.Struct({ projectId: Schema.String }))
      .handler(({ projectId }) => Effect.succeed([{ id: "t1", projectId, done: false }]))
  }
})

export type AppRouter = typeof appRouter

// Mount in Bun.serve, Cloudflare Workers, Hono, Next.js, etc.
export const handler = createRpcHandler(appRouter, { prefix: "/rpc" })
```

### 2. Call it from a typed client (browser / server)

Import `type AppRouter` only — zero server code enters your browser bundle:

```ts
import { createRpcClient, createTanStackQueryUtils, inProject } from "effect-auto-rpc"
import type { AppRouter } from "./server"

const client = createRpcClient<AppRouter>({
  url: "http://localhost:3000/rpc",
  headers: () => ({ authorization: "Bearer user_1" }),
  onEntities: (entities) => {
    // Hydrate normalized stores / TanStack DB collections automatically
    console.log("hydrated", entities)
  }
})

// Direct Promise call (or client.users.me.effect() for Effect)
const me = await client.users.me()

// 1-fiber batching (single POST /rpc/__batch)
const { results, entities } = await client.$batch({
  me: client.users.me.$call(),
  tasks: client.tasks.list.$call({ projectId: "proj_1" })
})

// TanStack Query v5 proxy
const api = createTanStackQueryUtils(client, { interceptors: [inProject("proj_1")] })
const queryOptions = api.tasks.list.queryOptions({ input: { projectId: "proj_1" }, staleTime: 30_000 })
```

### 3. Native `File` uploads

```ts
import { Effect, Schema } from "effect"
import { RpcFile, rpc } from "effect-auto-rpc"

const uploadAvatar = rpc
  .input(Schema.Struct({ file: RpcFile, label: Schema.String }))
  .handler(({ file, label }) => Effect.succeed({ name: file.name, size: file.size, label }))
```

`createRpcClient` automatically switches to `multipart/form-data` whenever an input contains a `File`, and `GET /rpc/openapi.json` emits `format: binary`.

## Runnable Example

Run the self-contained end-to-end example (`examples/basic.ts` — server, typed client, lossless `Date`/`BigInt`, 1-fiber `$batch`, TanStack Query proxy, and OpenAPI 3.1):

```bash
bun install
bun run example
```

## API Overview

| Export | Purpose |
| --- | --- |
| `rpc`, `router` | Contract-first Effect v4 procedure builder (`.input()`, optional `.output()`, `.errors()`, `.use()`, `.handler()`) |
| `createRpcHandler` | Web-Standard Fetch handler (`POST /rpc/<path>`, `POST /rpc/__batch`, `GET /rpc/openapi.json`) |
| `createRpcClient` | Type-only Promise + `.effect()` client with `$batch()`, `$batchEffect()`, multipart uploads, and `onEntities` |
| `createTanStackQueryUtils`, `inProject` | TanStack Query v5 proxy with `.queryOptions()`, `.mutationOptions()`, `.key()`, and `prefetchDiff()` |
| `RpcRequest`, `EntityPoolCollector`, `RpcFile` | Request context service, entity hydration collector, and binary file schema |
| `generateOpenApiDocument` | Direct OpenAPI 3.1.0 document generator from any router |

## License

MIT
