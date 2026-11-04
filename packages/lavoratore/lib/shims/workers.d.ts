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
