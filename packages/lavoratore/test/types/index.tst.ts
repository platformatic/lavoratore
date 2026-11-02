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
import { DurableObject, type DurableObjectNamespace, type DurableObjectState, WorkerEntrypoint, env } from '../../lib/shims/workers.js'

test('Lavoratore public types', () => {
  const config = {} as PlatformaticLavoratoreConfig

  expect(loadConfiguration('/tmp', config)).type.toBe<Promise<Configuration<PlatformaticLavoratoreConfig>>>()
  expect(create('/tmp', config)).type.toBe<Promise<LavoratoreCapability>>()
  expect(loadWranglerConfig('/tmp')).type.toBe<Promise<{ path: string | null, config: Record<string, unknown> }>>()
  expect(schema).type.toBe<JSONSchemaType<PlatformaticLavoratoreConfig>>()
  expect(schemaComponents).type.toBe<{ lavoratore: JSONSchemaType<object>, durableObjects: JSONSchemaType<object> }>()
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
