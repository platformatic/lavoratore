import type { Configuration } from '@platformatic/foundation'
import type { JSONSchemaType } from 'ajv'
import { expect, test } from 'tstyche'
import {
  LavoratoreCapability,
  type PlatformaticLavoratoreConfig,
  create,
  loadConfiguration,
  loadWranglerConfig,
  packageJson,
  schema,
  schemaComponents,
  version
} from '../../index.js'
import { exportKV, importKV, type KVExportedEntry } from '../../lib/kv/index.js'
import { DurableObject, type DurableObjectNamespace, type KVNamespace, type KVNamespaceListResult, type DurableObjectState, type WebSocket, WebSocketPair, WebSocketRequestResponsePair, WorkerEntrypoint, env } from '../../lib/shims/workers.js'

test('Lavoratore public types', () => {
  const config = {} as PlatformaticLavoratoreConfig

  expect(loadConfiguration('/tmp', config)).type.toBe<Promise<Configuration<PlatformaticLavoratoreConfig>>>()
  expect(create('/tmp', config)).type.toBe<Promise<LavoratoreCapability>>()
  expect(loadWranglerConfig('/tmp')).type.toBe<Promise<{ path: string | null, config: Record<string, unknown> }>>()
  expect(schema).type.toBe<JSONSchemaType<PlatformaticLavoratoreConfig>>()
  expect(schemaComponents).type.toBe<{ lavoratore: JSONSchemaType<object>, durableObjects: JSONSchemaType<object>, kvNamespaces: JSONSchemaType<object>, kv: JSONSchemaType<object> }>()
  expect(packageJson).type.toBe<Record<string, unknown>>()
  expect(version).type.toBe<string>()
  expect(new LavoratoreCapability('/tmp', config)).type.toBe<LavoratoreCapability>()
  expect(env).type.toBe<Record<string, unknown>>()
  expect(WorkerEntrypoint).type.toBeConstructableWith({ props: {}, exports: {}, waitUntil () {}, passThroughOnException () {} }, {})
})

test('Durable Objects types', () => {
  class Counter extends DurableObject {
    increment (): number {
      const value = (this.ctx.storage.kv.get<number>('value') ?? 0) + 1
      this.ctx.storage.kv.put('value', value)
      this.ctx.storage.sql.exec<{ count: number }>('SELECT count(*) AS count FROM items').one().count
      return value
    }
  }

  expect(Counter).type.toBeConstructableWith({} as DurableObjectState, {})

  const namespace = {} as DurableObjectNamespace
  const stub = namespace.getByName('a')
  expect(stub.id.toString()).type.toBe<string>()
  expect(stub.fetch('http://localhost')).type.toBe<Promise<Response>>()
  expect(namespace.idFromName('a').name).type.toBe<string | undefined>()
})

test('WebSocket types', () => {
  const pair = new WebSocketPair()
  const [client, server] = pair

  expect(pair[0]).type.toBe<WebSocket>()
  expect(client).type.toBe<WebSocket>()
  expect(server.accept()).type.toBe<void>()
  expect(server.send('text')).type.toBe<void>()
  expect(server.send(new Uint8Array(1))).type.toBe<void>()
  expect(server.close(1000, 'bye')).type.toBe<void>()
  expect(server.protocol).type.toBe<string>()
  expect(server.url).type.toBe<string | null>()

  server.addEventListener('message', event => {
    expect(event.data).type.toBe<string | ArrayBuffer>()
  })

  server.addEventListener('close', event => {
    expect(event.code).type.toBe<number>()
  })

  expect(server.send).type.not.toBeCallableWith({})
})

test('WebSocket Hibernation API types', () => {
  class ChatRoom extends DurableObject {
    fetch (): Response {
      const [client, server] = new WebSocketPair()
      this.ctx.acceptWebSocket(server, ['lobby'])
      server.serializeAttachment({ name: 'alice' })
      this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong'))
      return new Response(null, { status: 101, webSocket: client } as ResponseInit)
    }

    webSocketMessage (ws: WebSocket, message: string | ArrayBuffer): void {
      for (const other of this.ctx.getWebSockets('lobby')) {
        other.send(message)
      }

      expect(this.ctx.getTags(ws)).type.toBe<string[]>()
      expect(ws.deserializeAttachment()).type.toBe<unknown>()
    }

    webSocketClose (ws: WebSocket, code: number, reason: string, wasClean: boolean): void {
      ws.close(code, reason)
      expect(wasClean).type.toBe<boolean>()
    }
  }

  expect(ChatRoom).type.toBeConstructableWith({} as DurableObjectState, {})

  const ctx = {} as DurableObjectState
  expect(ctx.getWebSocketAutoResponse()).type.toBe<WebSocketRequestResponsePair | null>()
  expect(ctx.getWebSocketAutoResponseTimestamp({} as WebSocket)).type.toBe<Date | null>()
  expect(ctx.getHibernatableWebSocketEventTimeout()).type.toBe<number | null>()
  expect(ctx.setHibernatableWebSocketEventTimeout(1000)).type.toBe<void>()
  expect(ctx.acceptWebSocket).type.not.toBeCallableWith({} as WebSocket, 'tag')
  expect(new WebSocketRequestResponsePair('a', 'b').response).type.toBe<string>()
})

test('KV types', async () => {
  const kv = {} as KVNamespace

  expect(kv.get('key')).type.toBe<Promise<string | null>>()
  expect(kv.get('key', 'text')).type.toBe<Promise<string | null>>()
  expect(kv.get<{ a: number }>('key', 'json')).type.toBe<Promise<{ a: number } | null>>()
  expect(kv.get('key', 'arrayBuffer')).type.toBe<Promise<ArrayBuffer | null>>()
  expect(kv.get('key', { type: 'stream', cacheTtl: 60 })).type.toBe<Promise<ReadableStream | null>>()
  expect(kv.get(['a', 'b'])).type.toBe<Promise<Map<string, string | null>>>()
  expect(kv.get<number>(['a', 'b'], 'json')).type.toBe<Promise<Map<string, number | null>>>()
  expect(kv.get).type.not.toBeCallableWith(['a'], 'arrayBuffer')

  const { value, metadata, cacheStatus } = await kv.getWithMetadata<{ owner: string }>('key')
  expect(value).type.toBe<string | null>()
  expect(metadata).type.toBe<{ owner: string } | null>()
  expect(cacheStatus).type.toBe<string | null>()
  expect(kv.getWithMetadata(['a'], 'text')).type.toBe<Promise<Map<string, { value: string | null, metadata: unknown, cacheStatus: string | null } | null>>>()

  expect(kv.put('key', 'value', { expirationTtl: 60, metadata: { a: 1 } })).type.toBe<Promise<void>>()
  expect(kv.put('key', new Uint8Array(1), { expiration: 1 })).type.toBe<Promise<void>>()
  expect(kv.put).type.not.toBeCallableWith('key', 1)
  expect(kv.delete('key')).type.toBe<Promise<void>>()

  const list = await kv.list<{ owner: string }>({ prefix: 'user:', limit: 10, cursor: null })
  expect(list).type.toBe<KVNamespaceListResult<{ owner: string }>>()

  if (!list.list_complete) {
    expect(list.cursor).type.toBe<string>()
  }

  expect(list.keys[0]!.metadata).type.toBe<{ owner: string } | undefined>()
  expect(importKV(kv, [{ key: 'a', value: 'b', expiration_ttl: 60, base64: false }])).type.toBe<Promise<{ count: number }>>()
  expect(importKV(kv, '[]')).type.toBe<Promise<{ count: number }>>()
  expect(exportKV(kv)).type.toBe<Promise<KVExportedEntry[]>>()
})
