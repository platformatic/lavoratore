import { deepStrictEqual, throws } from 'node:assert'
import { test } from 'node:test'
import { resolveDurableObjectsConfig } from '../lib/durable/config.js'
import { resolveKVNamespaces } from '../lib/kv/config.js'

test('KV namespaces are read from Wrangler and from the application configuration', () => {
  const wrangler = {
    kv_namespaces: [
      { binding: 'CACHE', id: 'abc', preview_id: 'preview' },
      { binding: 'PROVISIONED' },
      { binding: 'SHARDED', id: 'sharded' }
    ]
  }

  deepStrictEqual(
    resolveKVNamespaces({
      application: 'app',
      wrangler,
      options: { SHARDED: { shards: 16 }, EXTRA: 'extra', REMOTE: { id: 'remote', application: 'other' } }
    }),
    {
      CACHE: { id: 'abc', shards: 1, application: 'app' },
      PROVISIONED: { id: 'PROVISIONED', shards: 1, application: 'app' },
      SHARDED: { id: 'sharded', shards: 16, application: 'app' },
      EXTRA: { id: 'extra', shards: 1, application: 'app' },
      REMOTE: { id: 'remote', shards: 1, application: 'other' }
    }
  )

  throws(() => resolveKVNamespaces({ application: 'app', wrangler: {}, options: { KV: { shards: 0 } } }), {
    message: 'The KV namespace "KV" must have between 1 and 256 shards.'
  })
})

test('The internal classes cannot be used by the Worker', () => {
  throws(
    () => resolveDurableObjectsConfig({ application: 'app', root: '/', wrangler: { migrations: [{ tag: 'v1', new_sqlite_classes: ['$lavoratore:kv'] }] } }),
    { message: 'The Durable Object class name "$lavoratore:kv" is reserved.' }
  )

  throws(
    () => resolveDurableObjectsConfig({ application: 'app', root: '/', wrangler: {}, options: { bindings: { KV: { className: '$lavoratore:kv', application: 'other' } } } }),
    { message: 'The Durable Object binding "KV" references the reserved class "$lavoratore:kv".' }
  )
})
