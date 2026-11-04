import { RpcTarget } from 'capnweb'

export { RpcTarget }

export interface ExecutionContext {
  props: Record<string, unknown>
  exports: Record<string, (options?: { props?: Record<string, unknown> }) => RpcTarget>
  waitUntil (promise: Promise<unknown>): void
  passThroughOnException (): void
}

export declare const env: Record<string, unknown>
export declare function waitUntil (promise: Promise<unknown>): void
export declare function drainWaitUntil (): Promise<PromiseSettledResult<unknown>[]>
export declare function createExecutionContext (options?: { props?: Record<string, unknown>, exports?: ExecutionContext['exports'] }): ExecutionContext

export declare class WorkerEntrypoint<Env = Record<string, unknown>> extends RpcTarget {
  constructor (ctx: ExecutionContext, env: Env)
  ctx: ExecutionContext
  env: Env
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
