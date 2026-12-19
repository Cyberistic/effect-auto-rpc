import { JsonSchema, Option, Predicate as P, Schema, type SchemaAST } from "effect"
import { RPC_FILE_MARKER } from "./envelope.ts"
import { flattenRouter, type AnyProcedure, type Router } from "./procedure.ts"

export interface OpenApiOptions {
  readonly title?: string | undefined
  readonly version?: string | undefined
  readonly description?: string | undefined
  readonly prefix?: string | undefined
  readonly includeBatchEndpoint?: boolean | undefined
}

export interface OpenApiDocument {
  readonly openapi: "3.1.0"
  readonly info: { readonly title: string; readonly version: string; readonly description?: string | undefined }
  readonly paths: Record<string, Record<string, unknown>>
  readonly components: { readonly schemas: Record<string, JsonSchema.JsonSchema> }
}

const probeFile = typeof File !== "undefined" ? new File([], "__probe__") : undefined
const BINARY_SCHEMA: JsonSchema.JsonSchema = { type: "string", format: "binary" }

/** Detect whether an Effect v4 `SchemaAST` node represents a `File` upload without regex heuristics. */
export const isFileAst = (ast: SchemaAST.AST): boolean => {
  if (ast._tag !== "Declaration") return false
  if ((ast.annotations as Record<string, unknown> | undefined)?.[RPC_FILE_MARKER] === true) return true
  if (probeFile === undefined) return false
  try {
    const check = Schema.is(Schema.make(ast))
    return check(probeFile) && !check("") && !check({}) && !check(0)
  } catch {
    return false
  }
}

export const schemaContainsFile = (ast: SchemaAST.AST, seen = new Set<SchemaAST.AST>()): boolean => {
  if (seen.has(ast)) return false
  seen.add(ast)
  if (isFileAst(ast)) return true
  switch (ast._tag) {
    case "Objects": return ast.propertySignatures.some((p) => schemaContainsFile(p.type, seen)) || ast.indexSignatures.some((i) => schemaContainsFile(i.type, seen))
    case "Arrays": return ast.elements.some((e) => schemaContainsFile(e, seen)) || ast.rest.some((e) => schemaContainsFile(e, seen))
    case "Union": return ast.types.some((m) => schemaContainsFile(m, seen))
    case "Suspend": return schemaContainsFile(ast.thunk(), seen)
    default: return false
  }
}

const rewriteRefs = (node: unknown, binaryRefs: ReadonlySet<string>): unknown => {
  if (Array.isArray(node)) return node.map((v) => rewriteRefs(v, binaryRefs))
  if (!P.isObject(node)) return node
  const rec = node as Record<string, unknown>
  if (P.isString(rec.$ref) && rec.$ref.startsWith("#/$defs/")) {
    const name = rec.$ref.slice("#/$defs/".length)
    return binaryRefs.has(name) ? { ...BINARY_SCHEMA } : { $ref: `#/components/schemas/${name}` }
  }
  return Object.fromEntries(Object.entries(rec).map(([k, v]) => [k, rewriteRefs(v, binaryRefs)]))
}

const patchFileFields = (ast: SchemaAST.AST, js: JsonSchema.JsonSchema): JsonSchema.JsonSchema => {
  if (isFileAst(ast)) return { ...BINARY_SCHEMA }
  if (ast._tag === "Objects" && P.isObject(js.properties)) {
    const props = { ...(js.properties as Record<string, JsonSchema.JsonSchema>) }
    for (const p of ast.propertySignatures) if (P.isString(p.name) && props[p.name]) props[p.name] = patchFileFields(p.type, props[p.name]!)
    return { ...js, properties: props }
  }
  if (ast._tag === "Arrays" && P.isObject(js.items) && ast.rest[0]) {
    return { ...js, items: patchFileFields(ast.rest[0], js.items as JsonSchema.JsonSchema) }
  }
  if (ast._tag === "Union" && Array.isArray(js.anyOf)) {
    return { ...js, anyOf: (js.anyOf as ReadonlyArray<JsonSchema.JsonSchema>).map((b, i) => (ast.types[i] ? patchFileFields(ast.types[i]!, b) : b)) }
  }
  return js
}

const compileSchema = (schema: Schema.Top, components: Record<string, JsonSchema.JsonSchema>): JsonSchema.JsonSchema => {
  const doc = Schema.toJsonSchemaDocument(schema)
  const binaryRefs = new Set(Object.entries(doc.definitions).filter(([k, d]) => d.format === "binary" || k === "RpcFileEncoded" || k === "BinaryFormat").map(([k]) => k))
  for (const [key, def] of Object.entries(doc.definitions)) {
    if (!binaryRefs.has(key)) components[key] = rewriteRefs(def, binaryRefs) as JsonSchema.JsonSchema
  }
  return patchFileFields(schema.ast, rewriteRefs(doc.schema, binaryRefs) as JsonSchema.JsonSchema)
}

const envelopeSchema = (inner: JsonSchema.JsonSchema): JsonSchema.JsonSchema => ({
  type: "object",
  properties: { json: inner, meta: { type: "array", items: { type: "array" } } },
  required: ["json"]
})

const buildOperation = (pathKey: string, proc: AnyProcedure, components: Record<string, JsonSchema.JsonSchema>): Record<string, unknown> => {
  const isMultipart = Option.match(proc.inputSchema, { onNone: () => false, onSome: (s) => schemaContainsFile(s.ast) })
  const responses: Record<string, unknown> = {
    "200": {
      description: "Successful RPC response",
      content: { "application/json": { schema: envelopeSchema(Option.match(proc.outputSchema, { onNone: () => ({}), onSome: (s) => compileSchema(s, components) })) } }
    }
  }
  if (Option.isSome(proc.inputSchema)) responses["400"] = { description: "Invalid input or envelope" }
  if (isMultipart) responses["413"] = { description: "Multipart payload exceeds maxUploadBytes" }

  const byStatus = new Map<number, Array<JsonSchema.JsonSchema>>()
  for (const err of proc.errors.values()) {
    const list = byStatus.get(err.status) ?? []
    list.push(compileSchema(err.schema, components))
    byStatus.set(err.status, list)
  }
  for (const [status, schemas] of byStatus) {
    responses[String(status)] = {
      description: `Typed RPC error (${status})`,
      content: { "application/json": { schema: schemas.length === 1 ? schemas[0] : { oneOf: schemas } } }
    }
  }

  const segs = pathKey.split("/")
  const op: Record<string, unknown> = {
    operationId: pathKey.replaceAll("/", "_"),
    tags: proc.meta.tags ?? [segs.length > 1 ? segs[0]! : "default"],
    ...(proc.meta.summary !== undefined ? { summary: proc.meta.summary } : {}),
    ...(proc.meta.description !== undefined ? { description: proc.meta.description } : {}),
    responses
  }
  if (Option.isSome(proc.inputSchema)) {
    const inputSchema = compileSchema(proc.inputSchema.value, components)
    op.requestBody = {
      required: true,
      content: isMultipart ? { "multipart/form-data": { schema: inputSchema } } : { "application/json": { schema: envelopeSchema(inputSchema) } }
    }
  }
  return op
}

/** Generate an OpenAPI 3.1.0 document directly from a `effect-auto-rpc` router's Effect v4 Schemas. */
export const generateOpenApiDocument = (root: Router, options: OpenApiOptions = {}): OpenApiDocument => {
  const raw = (options.prefix ?? "/rpc").replace(/\/+$/, "")
  const prefix = raw.startsWith("/") ? raw : `/${raw}`
  const schemas: Record<string, JsonSchema.JsonSchema> = {}
  const paths: Record<string, Record<string, unknown>> = {}

  for (const [pathKey, proc] of flattenRouter(root)) paths[`${prefix}/${pathKey}`] = { post: buildOperation(pathKey, proc, schemas) }

  if (options.includeBatchEndpoint !== false) {
    paths[`${prefix}/__batch`] = {
      post: {
        operationId: "__batch",
        tags: ["batch"],
        summary: "Execute multiple RPC procedures concurrently inside one Effect fiber",
        requestBody: {
          required: true,
          content: {
            "application/json": {
              schema: {
                type: "object",
                properties: {
                  viewerId: { type: "string" },
                  calls: { type: "array", items: { type: "object", properties: { id: { type: "string" }, path: { type: "string" }, input: {} }, required: ["id", "path"] } }
                },
                required: ["calls"]
              }
            }
          }
        },
        responses: { "200": { description: "Batch results with deduplicated entity pool" } }
      }
    }
  }

  return {
    openapi: "3.1.0",
    info: { title: options.title ?? "effect-auto-rpc API", version: options.version ?? "1.0.0", ...(options.description !== undefined ? { description: options.description } : {}) },
    paths,
    components: { schemas }
  }
}
