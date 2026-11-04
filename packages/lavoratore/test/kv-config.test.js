import { deepStrictEqual, throws } from 'node:assert'
import { resolve } from 'node:path'
import { test } from 'node:test'
import { resolveKVConfig, resolveKVNamespaces } from '../lib/kv/config.js'

test('KV namespaces are read from Wrangler and from the application configuration', () => {
  const wrangler = {
    kv_namespaces: [
      { binding: 'CACHE', id: 'abc', preview_id: 'preview' },
      { binding: 'PROVISIONED' },
      { binding: 'OVERRIDDEN', id: 'wrangler' }
    ]
  }

  deepStrictEqual(resolveKVNamespaces({ wrangler, options: { OVERRIDDEN: { id: 'mine' }, EXTRA: 'extra', DEFAULT: {} } }), {
    CACHE: { id: 'abc' },
    PROVISIONED: { id: 'PROVISIONED' },
    OVERRIDDEN: { id: 'mine' },
    EXTRA: { id: 'extra' },
    DEFAULT: { id: 'DEFAULT' }
  })
})

test('The KV store defaults to SQLite, without a cache', () => {
  deepStrictEqual(resolveKVConfig({ root: '/app' }), {
    type: 'sqlite',
    url: null,
    path: resolve('/app', '.lavoratore/kv'),
    blobs: null,
    blobThreshold: 1048576,
    cache: null,
    sweepInterval: 60000
  })

  // Empty values come from missing environment variables
  deepStrictEqual(resolveKVConfig({ root: '/app', options: { store: '', blobs: '', path: 'data' } }).path, resolve('/app', 'data'))
})

test('The Postgres KV store is cached by default, and can use S3 for large values', () => {
  deepStrictEqual(
    resolveKVConfig({ root: '/app', options: { store: 'postgres://localhost/db', blobs: 's3://bucket/kv', blobThreshold: 4096 } }),
    {
      type: 'postgres',
      url: 'postgres://localhost/db',
      path: null,
      blobs: 's3://bucket/kv',
      blobThreshold: 4096,
      cache: { ttl: 60, maxBytes: 67108864 },
      sweepInterval: 60000
    }
  )

  deepStrictEqual(resolveKVConfig({ root: '/app', options: { store: 'postgres://localhost/db', cache: false } }).cache, null)
  deepStrictEqual(resolveKVConfig({ root: '/app', options: { cache: { ttl: 300 } } }).cache, { ttl: 300, maxBytes: 67108864 })

  throws(() => resolveKVConfig({ root: '/app', options: { store: 'mysql://localhost/db' } }), {
    message: 'Unsupported KV store URL "mysql://…": only Postgres and Valkey (redis:// or rediss://) URLs are supported.'
  })
  throws(() => resolveKVConfig({ root: '/app', options: { blobs: 's3://bucket/kv' } }), { message: 'The KV blob store requires a Postgres or Valkey store.' })
  throws(() => resolveKVConfig({ root: '/app', options: { store: 'postgres://localhost/db', blobs: 'https://bucket' } }), {
    message: 'Unsupported KV blob store URL "https://…": only S3 URLs are supported.'
  })
})

test('The Valkey KV store is cached by default, with a lower threshold for S3', () => {
  deepStrictEqual(resolveKVConfig({ root: '/app', options: { store: 'redis://localhost:6379?keyPrefix=kv', blobs: 's3://bucket/kv' } }), {
    type: 'valkey',
    url: 'redis://localhost:6379?keyPrefix=kv',
    path: null,
    blobs: 's3://bucket/kv',
    blobThreshold: 65536,
    cache: { ttl: 60, maxBytes: 67108864 },
    sweepInterval: 60000
  })

  deepStrictEqual(resolveKVConfig({ root: '/app', options: { store: 'rediss://localhost:6379' } }).type, 'valkey')
})
