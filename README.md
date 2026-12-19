# effect-auto-rpc

A clean, standalone **Effect v4-native RPC framework** (~1,000 LOC, zero `@orpc/*` dependencies, `effect` as its sole runtime dependency).

Built for zero-friction migration from oRPC to Effect v4, with **1 single Effect fiber per HTTP request**, lossless wire envelopes, first-class diff-only batching + entity-pool hydration for `@tinyquery/ts` and TanStack DB, native multipart `File` uploads, OpenAPI 3.1 generation, and a drop-in TanStack Query proxy.

## Architecture

| Module | Responsibility |
| --- | --- |
| `src/envelope.ts` | oRPC-compatible `{ json, meta }` wire codec (`Date`, `BigInt`, `Set`, `Map`, `RegExp`, `undefined`), `RpcFile` schema, multipart parser with `maxUploadBytes` cap |
| `src/procedure.ts` | Contract-first Effect v4 builder (`rpc`, `.input()`, optional `.output()`, `.errors()`, `.use(Layer \| Effect)`, `.handler()`), nested `router()`, `RpcRequest`, `EntityPoolCollector` |
| `src/handler.ts` | Web-Standard Fetch handler (`createRpcHandler`) — `POST /rpc/<path>`, `POST /rpc/__batch` (1-fiber concurrent fan-out), `GET /openapi.json`, defect redaction |
| `src/openapi.ts` | OpenAPI 3.1.0 generator from Effect v4 Schemas (`Schema.toJsonSchemaDocument` + AST binary detection, zero regex heuristics) |
| `src/client.ts` | Type-only `createRpcClient<AppRouter>()` with Promise + `.effect()` calls, automatic multipart upload switching, `$batch()`, and `onEntities` hydration hook |
| `src/tanstack.ts` | Drop-in TanStack Query v5 proxy (`createTanStackQueryUtils`) with `.queryOptions()`, `.mutationOptions()`, `.key()`, composable `inProject` interceptors, and `prefetchDiff()` |

## Quickstart

```ts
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
} from "effect-auto-rpc"

class CurrentUser extends Context.Service<CurrentUser, { readonly id: string }>()("app/CurrentUser") {}

class UnauthorizedError extends Schema.TaggedError<UnauthorizedError>()("UnauthorizedError", {
  reason: Schema.String
}) {
  static readonly httpStatus = 401
}

// Pure Effect Layer middleware — runs in the SAME fiber as the handler (zero runPromise ping-pong!)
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
  }
})

export type AppRouter = typeof appRouter

// Server (Bun / Cloudflare Workers / Node / Hono / Meow)
const handler = createRpcHandler(appRouter, { prefix: "/rpc" })

// Client (imports `type AppRouter` only — zero server code in browser bundle)
const client = createRpcClient<AppRouter>({
  url: "http://localhost:3000/rpc",
  headers: () => ({ authorization: "Bearer user_1" }),
  onEntities: (entities) => {
    // Hydrate TanStack DB collections immediately
    console.log("hydrated", entities.length)
  }
})

// TanStack Query proxy with project scoping
const api = createTanStackQueryUtils(client, {
  interceptors: [inProject("proj_42")]
})
const opts = api.users.me.queryOptions()
```

## Migrating from oRPC

- **Wire compatibility**: Endpoints remain `POST /rpc/<router>/<proc>` speaking `{ json, meta }`. Existing webapps and Python SDKs talk to `effect-auto-rpc` without wire breakage.
- **No `runPromise` ping-pong**: Replace oRPC `.middleware(({ context, next }) => runtime.runPromise(...))` with pure Effect `.use(Layer.effect(...))`. Every HTTP request runs in 1 fiber.
- **Optional `.output()`**: Leave `.output()` off large read procedures to skip response validation overhead; attach `.output(Schema)` where strict response contracts are required.
- **Native `File` uploads**: Use `RpcFile` (or `Schema.instanceOf(File)`) directly in `.input(Schema.Struct({ file: RpcFile, title: Schema.String }))`. Both runtime multipart parsing (`maxUploadBytes`) and OpenAPI 3.1 `format: binary` derive directly from the Schema AST.

## `@tinyquery/ts` + `@meowkit/meow` Integration

```ts
// Mount directly inside a @meowkit/meow or Web-Standard Fetch server:
const rpcHandler = createRpcHandler(appRouter, {
  prefix: "/rpc",
  runtimeLayer: TinyQueryLiveLayer, // exposes RequestResolver.makeGrouped DB loaders
  maxUploadBytes: 25 * 1024 * 1024
})

// When the frontend calls `api.prefetchDiff(queryClient, { user, projects, tasks })`:
// 1. Sends ONE POST /rpc/__batch request.
// 2. effect-auto-rpc executes all 3 procedures concurrently inside ONE Effect fiber.
// 3. @tinyquery/ts RequestResolver.makeGrouped collapses all DB lookups into 1 SQL RTT.
// 4. EntityPoolCollector returns deduplicated `{ table, pk, record }[]` alongside `{ results }`
//    to hydrate TanStack Query + TanStack DB in a single round-trip.
```
