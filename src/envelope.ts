import { Effect, Option, Predicate as P, Schema, SchemaTransformation } from "effect"

export const RPC_FILE_MARKER = "effect-auto-rpc/file" as const
export type EnvelopeMetaType = "date" | "bigint" | "set" | "map" | "undefined" | "regexp"
export type EnvelopeMetaEntry = readonly [path: ReadonlyArray<string | number>, type: EnvelopeMetaType]
export interface WireEnvelope { readonly json: unknown; readonly meta?: ReadonlyArray<EnvelopeMetaEntry> | undefined }

export class InvalidEnvelopeError extends Schema.TaggedError<InvalidEnvelopeError>()("InvalidEnvelopeError", { message: Schema.String }) {
  static readonly httpStatus = 400
}
export class PayloadTooLargeError extends Schema.TaggedError<PayloadTooLargeError>()("PayloadTooLargeError", { maxBytes: Schema.Number, receivedBytes: Schema.Number }) {
  static readonly httpStatus = 413
}

export const isFile = (value: unknown): value is File => typeof File !== "undefined" && value instanceof File

const BinaryFilePlaceholder = Schema.String.check(
  Schema.makeFilter(() => true, { identifier: "BinaryFormat", title: "File", description: "Binary file upload", toJsonSchema: () => ({ format: "binary" }) })
)

/** Effect v4 Schema for Web-Standard `File` uploads with OpenAPI 3.1 `format: binary` metadata. */
export const RpcFile = Schema.declare(isFile, {
  identifier: "RpcFile",
  title: "File",
  description: "Uploaded binary file",
  expected: "File",
  [RPC_FILE_MARKER]: true,
  toCodecJson: () =>
    Schema.link<File>()(
      BinaryFilePlaceholder,
      SchemaTransformation.transform({ decode: (name) => new File([], name), encode: (file) => file.name })
    )
})
export type RpcFile = typeof RpcFile.Type

const isPlainObject = (v: unknown): v is Record<string, unknown> => {
  if (!P.isObject(v) || v === null) return false
  const proto = Object.getPrototypeOf(v)
  return proto === Object.prototype || proto === null
}
const isContainer = (v: unknown): v is Record<string | number, unknown> => v !== null && typeof v === "object"

/** Serialize any JS value into an oRPC-compatible `{ json, meta }` wire envelope. */
export const serializeEnvelope = (value: unknown): WireEnvelope => {
  const meta: Array<EnvelopeMetaEntry> = []
  const walk = (node: unknown, path: ReadonlyArray<string | number>): unknown => {
    if (node === undefined) return (meta.push([path, "undefined"]), null)
    if (node === null || P.isString(node) || P.isNumber(node) || P.isBoolean(node)) return node
    if (typeof node === "bigint") return (meta.push([path, "bigint"]), node.toString())
    if (node instanceof Date) return (meta.push([path, "date"]), Number.isNaN(node.getTime()) ? "Invalid Date" : node.toISOString())
    if (node instanceof RegExp) return (meta.push([path, "regexp"]), node.toString())
    if (node instanceof Set) return (meta.push([path, "set"]), Array.from(node, (x, i) => walk(x, [...path, i])))
    if (node instanceof Map) return (meta.push([path, "map"]), Array.from(node, ([k, v], i) => [walk(k, [...path, i, 0]), walk(v, [...path, i, 1])]))
    if (Array.isArray(node)) return node.map((x, i) => walk(x, [...path, i]))
    if (P.isObject(node)) {
      return Object.fromEntries(Object.keys(node).map((k) => [k, walk((node as Record<string, unknown>)[k], [...path, k])]))
    }
    return node
  }
  const json = walk(value, [])
  return meta.length > 0 ? { json, meta } : { json }
}

const reviveValue = (raw: unknown, kind: EnvelopeMetaType): unknown => {
  switch (kind) {
    case "undefined": return undefined
    case "bigint": return BigInt(String(raw))
    case "date": return new Date(String(raw))
    case "regexp": {
      const s = String(raw), slash = s.lastIndexOf("/")
      return slash > 0 ? new RegExp(s.slice(1, slash), s.slice(slash + 1)) : new RegExp(s)
    }
    case "set": return new Set(Array.isArray(raw) ? raw : [])
    case "map": return new Map(Array.isArray(raw) ? (raw as ReadonlyArray<readonly [unknown, unknown]>) : [])
  }
}

const cloneJson = (v: unknown): unknown =>
  Array.isArray(v) ? v.map(cloneJson) : isPlainObject(v) ? Object.fromEntries(Object.entries(v).map(([k, x]) => [k, cloneJson(x)])) : v

/** Deserialize `{ json, meta }` deepest-first so nested containers receive revived children. */
export const deserializeEnvelope = (envelope: WireEnvelope): unknown => {
  if (!envelope.meta || envelope.meta.length === 0) return envelope.json
  let root = cloneJson(envelope.json)
  for (const [path, kind] of [...envelope.meta].sort((a, b) => b[0].length - a[0].length)) {
    if (path.length === 0) { root = reviveValue(root, kind); continue }
    let cursor: unknown = root
    for (let i = 0; i < path.length - 1; i++) cursor = isContainer(cursor) ? cursor[path[i]!] : undefined
    if (isContainer(cursor)) cursor[path[path.length - 1]!] = reviveValue(cursor[path[path.length - 1]!], kind)
  }
  return root
}

const decodeMeta = Schema.decodeUnknownEffect(
  Schema.Array(Schema.Tuple([Schema.Array(Schema.Union([Schema.String, Schema.Number])), Schema.Literals(["date", "bigint", "set", "map", "undefined", "regexp"])]))
)

export const parseWireEnvelope = Effect.fnUntraced(function* (raw: unknown): Effect.fn.Return<unknown, InvalidEnvelopeError> {
  if (!isPlainObject(raw) || !("json" in raw)) return raw
  if (raw.meta === undefined) return raw.json
  const meta = yield* decodeMeta(raw.meta).pipe(Effect.mapError((e) => new InvalidEnvelopeError({ message: `Invalid envelope meta: ${e.message}` })))
  return yield* Effect.try({
    try: () => deserializeEnvelope({ json: raw.json, meta }),
    catch: (c) => new InvalidEnvelopeError({ message: `Failed to deserialize envelope: ${String(c)}` })
  })
})

export const containsFile = (v: unknown): boolean =>
  isFile(v) || (Array.isArray(v) && v.some(containsFile)) || (isPlainObject(v) && Object.values(v).some(containsFile))

const ENVELOPE_FIELD = "__effect-auto-rpc_envelope"
const FILE_REF_KEY = "__effect-auto-rpc_file_ref"
const MULTIPART_OVERHEAD = 64 * 1024

export const encodeMultipartBody = (value: unknown): FormData => {
  const form = new FormData()
  let idx = 0
  const strip = (node: unknown): unknown => {
    if (isFile(node)) { const ref = `file_${idx++}`; form.append(ref, node, node.name); return { [FILE_REF_KEY]: ref } }
    if (Array.isArray(node)) return node.map(strip)
    if (isPlainObject(node)) return Object.fromEntries(Object.entries(node).map(([k, v]) => [k, strip(v)]))
    return node
  }
  form.append(ENVELOPE_FIELD, JSON.stringify(serializeEnvelope(strip(value))))
  return form
}

const hydrateFiles = (node: unknown, files: ReadonlyMap<string, File>): unknown => {
  if (isPlainObject(node) && P.isString(node[FILE_REF_KEY]) && Object.keys(node).length === 1) return files.get(node[FILE_REF_KEY])
  if (Array.isArray(node)) return node.map((x) => hydrateFiles(x, files))
  if (isPlainObject(node)) return Object.fromEntries(Object.entries(node).map(([k, v]) => [k, hydrateFiles(v, files)]))
  return node
}

const parseJsonText = (text: string): Effect.Effect<unknown, InvalidEnvelopeError> =>
  Effect.try({ try: () => JSON.parse(text) as unknown, catch: (c) => new InvalidEnvelopeError({ message: `Invalid JSON body: ${String(c)}` }) })

/** Parse `multipart/form-data` enforcing `maxUploadBytes` on file bytes (supports raw FormData & effect-auto-rpc envelope). */
export const parseMultipartRequest = Effect.fnUntraced(function* (
  request: Request,
  maxUploadBytes: number
): Effect.fn.Return<unknown, PayloadTooLargeError | InvalidEnvelopeError> {
  const declared = Number(Option.getOrElse(Option.fromNullishOr(request.headers.get("content-length")), () => "0"))
  if (Number.isFinite(declared) && declared > maxUploadBytes + MULTIPART_OVERHEAD) {
    return yield* new PayloadTooLargeError({ maxBytes: maxUploadBytes, receivedBytes: declared })
  }
  const form = yield* Effect.tryPromise({
    try: () => request.formData(),
    catch: (c) => new InvalidEnvelopeError({ message: `Invalid multipart body: ${String(c)}` })
  })
  let totalFileBytes = 0
  const filesByKey = new Map<string, File>()
  let envelopeField: string | undefined
  const plain: Record<string, unknown> = {}

  for (const [key, entry] of form.entries()) {
    if (isFile(entry)) {
      totalFileBytes += entry.size
      if (totalFileBytes > maxUploadBytes) return yield* new PayloadTooLargeError({ maxBytes: maxUploadBytes, receivedBytes: totalFileBytes })
      filesByKey.set(key, entry)
    }
    if (key === ENVELOPE_FIELD && P.isString(entry)) { envelopeField = entry; continue }
    const prev = plain[key]
    plain[key] = prev === undefined ? entry : Array.isArray(prev) ? [...prev, entry] : [prev, entry]
  }
  return envelopeField !== undefined ? hydrateFiles(yield* parseWireEnvelope(yield* parseJsonText(envelopeField)), filesByKey) : plain
})

export const parseJsonRequest = Effect.fnUntraced(function* (request: Request): Effect.fn.Return<unknown, InvalidEnvelopeError> {
  const text = yield* Effect.tryPromise({
    try: () => request.text(),
    catch: (c) => new InvalidEnvelopeError({ message: `Failed to read request body: ${String(c)}` })
  })
  return text.trim().length === 0 ? undefined : yield* parseWireEnvelope(yield* parseJsonText(text))
})
