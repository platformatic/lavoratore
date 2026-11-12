import { RpcTarget } from 'capnweb'

export { RpcTarget }

export interface ExecutionContext {
  props: Record<string, unknown>
  exports: Record<string, (options?: { props?: Record<string, unknown> }) => RpcTarget>
  waitUntil (promise: Promise<unknown>): void
  passThroughOnException (): void
}

export declare const env: Record<string, unknown>
export declare const exports: ExecutionContext['exports']
export declare function waitUntil (promise: Promise<unknown>): void
export declare function drainWaitUntil (): Promise<PromiseSettledResult<unknown>[]>
export declare function createExecutionContext (options?: { props?: Record<string, unknown>, exports?: ExecutionContext['exports'] }): ExecutionContext

export declare class WorkerEntrypoint<Env = Record<string, unknown>> extends RpcTarget {
  constructor (ctx: ExecutionContext, env: Env)
  ctx: ExecutionContext
  env: Env
  fetch? (request: Request): Response | Promise<Response>
  queue? (batch: MessageBatch): void | Promise<void>
}

export interface WebSocketErrorEvent extends Event {
  readonly message: string
  readonly error: unknown
}

export interface WebSocketEventMap {
  open: Event
  message: MessageEvent<string | ArrayBuffer>
  close: CloseEvent
  error: WebSocketErrorEvent
}

// A server-side WebSocket, an end of a WebSocketPair
export interface WebSocket extends EventTarget {
  readonly readyState: number
  readonly url: string | null
  readonly protocol: string
  readonly extensions: string
  onopen: ((event: Event) => void) | null
  onmessage: ((event: MessageEvent<string | ArrayBuffer>) => void) | null
  onclose: ((event: CloseEvent) => void) | null
  onerror: ((event: WebSocketErrorEvent) => void) | null
  accept (): void
  send (message: string | ArrayBuffer | ArrayBufferView): void
  close (code?: number, reason?: string): void
  serializeAttachment (value: unknown): void
  deserializeAttachment (): unknown
  addEventListener<K extends keyof WebSocketEventMap> (type: K, listener: (event: WebSocketEventMap[K]) => void, options?: boolean | AddEventListenerOptions): void
  addEventListener (type: string, listener: EventListenerOrEventListenerObject | null, options?: boolean | AddEventListenerOptions): void
}

// Also available as a global in the Worker thread
export declare class WebSocketPair {
  constructor ()
  readonly 0: WebSocket
  readonly 1: WebSocket
  [Symbol.iterator] (): IterableIterator<WebSocket>
}

// Also available as a global in the Worker thread
export declare class WebSocketRequestResponsePair {
  constructor (request: string, response: string)
  readonly request: string
  readonly response: string
}

// The ResponseInit accepted by the Response constructor of the Worker thread
export interface WebSocketResponseInit extends ResponseInit {
  status: 101
  webSocket: WebSocket
}

export interface DurableObjectId {
  readonly name?: string
  toString (): string
  equals (other: DurableObjectId): boolean
}

export interface SqlStorageCursor<T extends Record<string, unknown> = Record<string, unknown>> extends IterableIterator<T> {
  readonly columnNames: string[]
  readonly rowsRead: number
  readonly rowsWritten: number
  toArray (): T[]
  one (): T
  raw (): IterableIterator<unknown[]>
}

export interface SqlStorage {
  exec<T extends Record<string, unknown> = Record<string, unknown>> (query: string, ...bindings: unknown[]): SqlStorageCursor<T>
  readonly databaseSize: number
}

export interface DurableObjectListOptions {
  start?: string
  startAfter?: string
  end?: string
  prefix?: string
  reverse?: boolean
  limit?: number
}

export interface SyncKvStorage {
  get<T = unknown> (key: string): T | undefined
  put<T> (key: string, value: T): void
  delete (key: string): boolean
  list<T = unknown> (options?: DurableObjectListOptions): Iterable<[string, T]>
}

export interface DurableObjectTransaction {
  get<T = unknown> (key: string): Promise<T | undefined>
  get<T = unknown> (keys: string[]): Promise<Map<string, T>>
  put<T> (key: string, value: T): Promise<void>
  put<T> (entries: Record<string, T>): Promise<void>
  delete (key: string): Promise<boolean>
  delete (keys: string[]): Promise<number>
  deleteAll (): Promise<void>
  list<T = unknown> (options?: DurableObjectListOptions): Promise<Map<string, T>>
  getAlarm (): Promise<number | null>
  setAlarm (scheduledTime: number | Date): Promise<void>
  deleteAlarm (): Promise<void>
  rollback (): void
}

export interface DurableObjectStorage extends Omit<DurableObjectTransaction, 'rollback'> {
  readonly sql: SqlStorage
  readonly kv: SyncKvStorage
  transaction<T> (closure: (txn: DurableObjectTransaction) => Promise<T>): Promise<T>
  transactionSync<T> (fn: () => T): T
  sync (): Promise<void>
}

export interface DurableObjectState {
  readonly id: DurableObjectId
  readonly storage: DurableObjectStorage
  readonly exports: ExecutionContext['exports']
  readonly props: Record<string, never>
  blockConcurrencyWhile<T> (fn: () => Promise<T>): Promise<T>
  waitUntil (promise: Promise<unknown>): void
  abort (reason?: string): never
  acceptWebSocket (ws: WebSocket, tags?: string[]): void
  getWebSockets (tag?: string): WebSocket[]
  getTags (ws: WebSocket): string[]
  setWebSocketAutoResponse (pair?: WebSocketRequestResponsePair | null): void
  getWebSocketAutoResponse (): WebSocketRequestResponsePair | null
  getWebSocketAutoResponseTimestamp (ws: WebSocket): Date | null
  setHibernatableWebSocketEventTimeout (timeoutMs?: number | null): void
  getHibernatableWebSocketEventTimeout (): number | null
}

export interface AlarmInvocationInfo {
  retryCount: number
  isRetry: boolean
}

export declare class DurableObject<Env = Record<string, unknown>> extends RpcTarget {
  constructor (ctx: DurableObjectState, env: Env)
  ctx: DurableObjectState
  env: Env
  fetch? (request: Request): Response | Promise<Response>
  alarm? (info: AlarmInvocationInfo): void | Promise<void>
  webSocketMessage? (ws: WebSocket, message: string | ArrayBuffer): void | Promise<void>
  webSocketClose? (ws: WebSocket, code: number, reason: string, wasClean: boolean): void | Promise<void>
  webSocketError? (ws: WebSocket, error: unknown): void | Promise<void>
}

export interface DurableObjectNamespace {
  newUniqueId (options?: { jurisdiction?: string }): DurableObjectId
  idFromName (name: string): DurableObjectId
  idFromString (id: string): DurableObjectId
  get (id: DurableObjectId, options?: { locationHint?: string }): DurableObjectStub
  getByName (name: string, options?: { locationHint?: string }): DurableObjectStub
  jurisdiction (name: string): DurableObjectNamespace
}

export type DurableObjectStub = {
  readonly id: DurableObjectId
  readonly name?: string
  fetch (input: RequestInfo | URL, init?: RequestInit): Promise<Response>
} & Record<string, (...args: any[]) => any>

export declare class WorkflowEntrypoint<Env = Record<string, unknown>> extends RpcTarget {
  constructor (ctx: ExecutionContext, env: Env)
  ctx: ExecutionContext
  env: Env
}

export type QueueContentType = 'text' | 'bytes' | 'json' | 'v8'

export interface QueueSendOptions {
  contentType?: QueueContentType
  delaySeconds?: number
}

export interface QueueSendBatchOptions {
  delaySeconds?: number
}

export interface MessageSendRequest<Body = unknown> {
  body: Body
  contentType?: QueueContentType
  delaySeconds?: number
}

// The env binding of a queue producer
export interface Queue<Body = unknown> {
  send (body: Body, options?: QueueSendOptions): Promise<void>
  sendBatch (messages: Iterable<MessageSendRequest<Body>>, options?: QueueSendBatchOptions): Promise<void>
}

export interface QueueRetryOptions {
  delaySeconds?: number
}

export interface Message<Body = unknown> {
  readonly id: string
  readonly timestamp: Date
  readonly body: Body
  readonly attempts: number
  ack (): void
  retry (options?: QueueRetryOptions): void
}

export interface MessageBatch<Body = unknown> {
  readonly queue: string
  readonly messages: readonly Message<Body>[]
  ackAll (): void
  retryAll (options?: QueueRetryOptions): void
}

// The handlers of an object based Worker
export interface ExportedHandler<Env = Record<string, unknown>, QueueBody = unknown> {
  fetch? (request: Request, env: Env, ctx: ExecutionContext): Response | Promise<Response>
  scheduled? (controller: { cron: string, scheduledTime: number, type: 'scheduled', noRetry (): void }, env: Env, ctx: ExecutionContext): void | Promise<void>
  queue? (batch: MessageBatch<QueueBody>, env: Env, ctx: ExecutionContext): void | Promise<void>
}

// Workers KV, see https://developers.cloudflare.com/kv/api/
export interface KVNamespaceGetOptions<Type> {
  type: Type
  cacheTtl?: number
}

export interface KVNamespacePutOptions {
  expiration?: number
  expirationTtl?: number
  metadata?: any | null
}

export interface KVNamespaceListOptions {
  limit?: number
  prefix?: string | null
  cursor?: string | null
}

export interface KVNamespaceListKey<Metadata, Key extends string = string> {
  name: Key
  expiration?: number
  metadata?: Metadata
}

export type KVNamespaceListResult<Metadata, Key extends string = string> =
  | { list_complete: false, keys: KVNamespaceListKey<Metadata, Key>[], cursor: string, cacheStatus: string | null }
  | { list_complete: true, keys: KVNamespaceListKey<Metadata, Key>[], cacheStatus: string | null }

export interface KVNamespaceGetWithMetadataResult<Value, Metadata> {
  value: Value | null
  metadata: Metadata | null
  cacheStatus: string | null
}

export interface KVNamespace<Key extends string = string> {
  get (key: Key, options?: Partial<KVNamespaceGetOptions<undefined>>): Promise<string | null>
  get (key: Key, type: 'text'): Promise<string | null>
  get<ExpectedValue = unknown> (key: Key, type: 'json'): Promise<ExpectedValue | null>
  get (key: Key, type: 'arrayBuffer'): Promise<ArrayBuffer | null>
  get (key: Key, type: 'stream'): Promise<ReadableStream | null>
  get (key: Key, options?: KVNamespaceGetOptions<'text'>): Promise<string | null>
  get<ExpectedValue = unknown> (key: Key, options?: KVNamespaceGetOptions<'json'>): Promise<ExpectedValue | null>
  get (key: Key, options?: KVNamespaceGetOptions<'arrayBuffer'>): Promise<ArrayBuffer | null>
  get (key: Key, options?: KVNamespaceGetOptions<'stream'>): Promise<ReadableStream | null>
  get (key: Key[], type: 'text'): Promise<Map<string, string | null>>
  get<ExpectedValue = unknown> (key: Key[], type: 'json'): Promise<Map<string, ExpectedValue | null>>
  get (key: Key[], options?: Partial<KVNamespaceGetOptions<undefined>>): Promise<Map<string, string | null>>
  get (key: Key[], options?: KVNamespaceGetOptions<'text'>): Promise<Map<string, string | null>>
  get<ExpectedValue = unknown> (key: Key[], options?: KVNamespaceGetOptions<'json'>): Promise<Map<string, ExpectedValue | null>>
  list<Metadata = unknown> (options?: KVNamespaceListOptions): Promise<KVNamespaceListResult<Metadata, Key>>
  put (key: Key, value: string | ArrayBuffer | ArrayBufferView | ReadableStream, options?: KVNamespacePutOptions): Promise<void>
  getWithMetadata<Metadata = unknown> (key: Key, options?: Partial<KVNamespaceGetOptions<undefined>>): Promise<KVNamespaceGetWithMetadataResult<string, Metadata>>
  getWithMetadata<Metadata = unknown> (key: Key, type: 'text'): Promise<KVNamespaceGetWithMetadataResult<string, Metadata>>
  getWithMetadata<ExpectedValue = unknown, Metadata = unknown> (key: Key, type: 'json'): Promise<KVNamespaceGetWithMetadataResult<ExpectedValue, Metadata>>
  getWithMetadata<Metadata = unknown> (key: Key, type: 'arrayBuffer'): Promise<KVNamespaceGetWithMetadataResult<ArrayBuffer, Metadata>>
  getWithMetadata<Metadata = unknown> (key: Key, type: 'stream'): Promise<KVNamespaceGetWithMetadataResult<ReadableStream, Metadata>>
  getWithMetadata<Metadata = unknown> (key: Key, options: KVNamespaceGetOptions<'text'>): Promise<KVNamespaceGetWithMetadataResult<string, Metadata>>
  getWithMetadata<ExpectedValue = unknown, Metadata = unknown> (key: Key, options: KVNamespaceGetOptions<'json'>): Promise<KVNamespaceGetWithMetadataResult<ExpectedValue, Metadata>>
  getWithMetadata<Metadata = unknown> (key: Key, options: KVNamespaceGetOptions<'arrayBuffer'>): Promise<KVNamespaceGetWithMetadataResult<ArrayBuffer, Metadata>>
  getWithMetadata<Metadata = unknown> (key: Key, options: KVNamespaceGetOptions<'stream'>): Promise<KVNamespaceGetWithMetadataResult<ReadableStream, Metadata>>
  getWithMetadata<Metadata = unknown> (key: Key[], type: 'text'): Promise<Map<string, KVNamespaceGetWithMetadataResult<string, Metadata> | null>>
  getWithMetadata<ExpectedValue = unknown, Metadata = unknown> (key: Key[], type: 'json'): Promise<Map<string, KVNamespaceGetWithMetadataResult<ExpectedValue, Metadata> | null>>
  getWithMetadata<Metadata = unknown> (key: Key[], options?: Partial<KVNamespaceGetOptions<undefined>>): Promise<Map<string, KVNamespaceGetWithMetadataResult<string, Metadata> | null>>
  getWithMetadata<Metadata = unknown> (key: Key[], options?: KVNamespaceGetOptions<'text'>): Promise<Map<string, KVNamespaceGetWithMetadataResult<string, Metadata> | null>>
  getWithMetadata<ExpectedValue = unknown, Metadata = unknown> (key: Key[], options?: KVNamespaceGetOptions<'json'>): Promise<Map<string, KVNamespaceGetWithMetadataResult<ExpectedValue, Metadata> | null>>
  delete (key: Key): Promise<void>
}

// R2 bucket bindings, backed by S3-compatible buckets
export interface R2Conditional {
  etagMatches?: string
  etagDoesNotMatch?: string
  uploadedBefore?: Date
  uploadedAfter?: Date
  secondsGranularity?: boolean
}

export type R2Range =
  | { offset: number, length?: number }
  | { offset?: number, length: number }
  | { suffix: number }

export interface R2HTTPMetadata {
  contentType?: string
  contentLanguage?: string
  contentDisposition?: string
  contentEncoding?: string
  cacheControl?: string
  cacheExpiry?: Date
}

export interface R2StringChecksums {
  md5?: string
  sha1?: string
  sha256?: string
  sha384?: string
  sha512?: string
}

export interface R2Checksums {
  readonly md5?: ArrayBuffer
  readonly sha1?: ArrayBuffer
  readonly sha256?: ArrayBuffer
  readonly sha384?: ArrayBuffer
  readonly sha512?: ArrayBuffer
  toJSON (): R2StringChecksums
}

export interface R2Object {
  readonly key: string
  readonly version: string
  readonly size: number
  readonly etag: string
  readonly httpEtag: string
  readonly checksums: R2Checksums
  readonly uploaded: Date
  readonly httpMetadata?: R2HTTPMetadata
  readonly customMetadata?: Record<string, string>
  readonly range?: R2Range
  readonly storageClass: string
  readonly ssecKeyMd5?: string
  writeHttpMetadata (headers: Headers): void
}

export interface R2ObjectBody extends R2Object {
  readonly body: ReadableStream<Uint8Array>
  readonly bodyUsed: boolean
  arrayBuffer (): Promise<ArrayBuffer>
  bytes (): Promise<Uint8Array>
  text (): Promise<string>
  json<T = unknown> (): Promise<T>
  blob (): Promise<Blob>
}

export type R2Objects = {
  objects: R2Object[]
  delimitedPrefixes: string[]
} & ({ truncated: true, cursor: string } | { truncated: false })

export interface R2GetOptions {
  onlyIf?: R2Conditional | Headers
  range?: R2Range | Headers
}

export type R2PutValue = ReadableStream | ArrayBuffer | ArrayBufferView | string | null | Blob

export interface R2PutOptions {
  onlyIf?: R2Conditional | Headers
  httpMetadata?: R2HTTPMetadata | Headers
  customMetadata?: Record<string, string>
  md5?: ArrayBuffer | ArrayBufferView | string
  sha1?: ArrayBuffer | ArrayBufferView | string
  sha256?: ArrayBuffer | ArrayBufferView | string
  sha384?: ArrayBuffer | ArrayBufferView | string
  sha512?: ArrayBuffer | ArrayBufferView | string
  storageClass?: string
}

export interface R2MultipartOptions {
  httpMetadata?: R2HTTPMetadata | Headers
  customMetadata?: Record<string, string>
  storageClass?: string
}

export interface R2ListOptions {
  limit?: number
  prefix?: string
  cursor?: string
  delimiter?: string
  startAfter?: string
  include?: ('httpMetadata' | 'customMetadata')[]
}

export interface R2UploadedPart {
  partNumber: number
  etag: string
}

export interface R2MultipartUpload {
  readonly key: string
  readonly uploadId: string
  uploadPart (partNumber: number, value: Exclude<R2PutValue, null>): Promise<R2UploadedPart>
  abort (): Promise<void>
  complete (uploadedParts: R2UploadedPart[]): Promise<R2Object>
}

export interface R2Bucket {
  head (key: string): Promise<R2Object | null>
  get (key: string, options: R2GetOptions & { onlyIf: R2Conditional | Headers }): Promise<R2ObjectBody | R2Object | null>
  get (key: string, options?: R2GetOptions): Promise<R2ObjectBody | null>
  put (key: string, value: R2PutValue, options: R2PutOptions & { onlyIf: R2Conditional | Headers }): Promise<R2Object | null>
  put (key: string, value: R2PutValue, options?: R2PutOptions): Promise<R2Object>
  delete (keys: string | string[]): Promise<void>
  list (options?: R2ListOptions): Promise<R2Objects>
  createMultipartUpload (key: string, options?: R2MultipartOptions): Promise<R2MultipartUpload>
  resumeMultipartUpload (key: string, uploadId: string): R2MultipartUpload
}
