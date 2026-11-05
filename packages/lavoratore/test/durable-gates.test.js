import { updateGlobals } from '@platformatic/globals'
import { RpcTarget, newMessagePortRpcSession } from 'capnweb'
import { deepStrictEqual, rejects, strictEqual } from 'node:assert'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { createApplicationKey } from '../lib/durable/ids.js'
import { Instance } from '../lib/durable/instance.js'
import { DurableObjectNamespace } from '../lib/durable/namespace.js'
import { PortAdapter } from '../lib/port.js'
import { RpcManager } from '../lib/rpc.js'

const key = createApplicationKey('secret', 'app')

// Calls to other objects and to a service binding, each made right after a write
class Caller {
  constructor (ctx, env) {
    this.ctx = ctx
    this.env = env
  }

  callObject (value) {
    this.ctx.storage.kv.put('value', value)
    return this.env.OTHER.getByName('other').ping(value)
  }

  fetchObject (value) {
    this.ctx.storage.kv.put('value', value)
    return this.env.OTHER.getByName('other').fetch('http://object/')
  }

  // The write happens after the first call left, and before the pipelined one
  callPipelined (value) {
    const child = this.env.OTHER.getByName('other').child()
    this.ctx.storage.kv.put('value', value)
    return child.ping(value)
  }

  callService (value) {
    this.ctx.storage.kv.put('value', value)
    return this.env.SERVICE.ping(value)
  }

  callServiceProperty (value) {
    this.ctx.storage.kv.put('value', value)
    return this.env.SERVICE.child.ping(value)
  }

  async callLater (signal) {
    this.ctx.storage.kv.put('value', 'lost')
    await signal
    return this.env.OTHER.getByName('other').ping('late')
  }
}

// What the callee sees when a call arrives: the value committed by the caller, read through another connection, and
// whether the replication of the caller completed
function createProbe (path, log) {
  return label => {
    const db = new DatabaseSync(path, { readOnly: true })

    try {
      const row = db.prepare("SELECT count(*) AS count FROM _cf_KV WHERE key = 'value'").get()
      log.push({ call: label, committed: row.count === 1, replicated: log.filter(entry => entry === 'replicated').length })
    } finally {
      db.close()
    }
  }
}

function createRouter (probe) {
  return {
    invoke (application, className, id, name, method, args) {
      probe(method)

      if (method === 'child') {
        return Promise.resolve({
          ping (value) {
            probe('child.ping')
            return value
          }
        })
      }

      return Promise.resolve(method === 'fetch' ? 'fetched' : args[0])
    }
  }
}

class Service extends RpcTarget {
  #probe

  constructor (probe) {
    super()
    this.#probe = probe
  }

  ping (value) {
    this.#probe('service.ping')
    return value
  }

  get child () {
    return new ServiceChild(this.#probe)
  }
}

class ServiceChild extends RpcTarget {
  #probe

  constructor (probe) {
    super()
    this.#probe = probe
  }

  ping (value) {
    this.#probe('service.child.ping')
    return value
  }
}

// A service binding whose application is served in this thread through a fake messaging
function createServiceBinding (t, probe) {
  const ports = []

  updateGlobals({
    messaging: {
      send (service, name, { port }) {
        ports.push(port)
        newMessagePortRpcSession(new PortAdapter(port), new Service(probe))
        return Promise.resolve()
      }
    }
  })

  const rpc = new RpcManager({ error () {} })

  t.after(() => {
    rpc.close()

    for (const port of ports) {
      port.close()
    }

    updateGlobals({ messaging: undefined })
  })

  return rpc.createBinding({ service: 'service' })
}

// replicate is null for local storage. Otherwise each replication takes some time, and is logged when it completes.
async function createCaller (t, { replicated = false } = {}) {
  const dir = await mkdtemp(join(tmpdir(), 'lavoratore-gates-'))
  const path = join(dir, 'object.sqlite')
  const log = []
  const probe = createProbe(path, log)

  const env = {
    OTHER: new DurableObjectNamespace({ router: createRouter(probe), application: 'app', className: 'Other', key }),
    SERVICE: createServiceBinding(t, probe)
  }

  const replicate = replicated
    ? async () => {
      await sleep(20)
      log.push('replicated')
      return null
    }
    : null

  const instance = new Instance({
    record: { className: 'Caller', sql: true },
    objectKey: 'app/ns/id',
    id: { toString: () => 'id' },
    Class: Caller,
    env,
    exports: {},
    idleTimeout: 60000,
    logger: { warn () {}, error () {}, debug () {} },
    onIdle () {},
    onReset () {},
    onAlarmChange () {},
    renewLease () {},
    replicate
  })

  instance.leaseValidUntil = Infinity
  instance.ready = instance.start(path, 1)
  await instance.ready

  t.after(async () => {
    await instance.close(() => {})
    await rm(dir, { recursive: true, force: true, maxRetries: 10 })
  })

  // Only the entries of the calls made by the test
  log.length = 0
  return { instance, log }
}

for (const replicated of [false, true]) {
  const storage = replicated ? 'replicated' : 'local'

  // With replicated storage, the call leaves only after the replication covering the write completed
  const expected = call => ({ call, committed: true, replicated: replicated ? 1 : 0 })

  test(`calls to other Durable Objects wait for the output gate (${storage} storage)`, async t => {
    const { instance, log } = await createCaller(t, { replicated })

    strictEqual(await instance.call('callObject', [1]), 1)
    deepStrictEqual(log.filter(entry => entry !== 'replicated'), [expected('ping')])

    log.length = 0
    strictEqual(await instance.call('fetchObject', [2]), 'fetched')
    deepStrictEqual(log.filter(entry => entry !== 'replicated').map(({ call, committed }) => ({ call, committed })), [{ call: 'fetch', committed: true }])
  })

  test(`pipelined calls on the results of Durable Object stubs wait for the output gate (${storage} storage)`, async t => {
    const { instance, log } = await createCaller(t, { replicated })

    strictEqual(await instance.call('callPipelined', [3]), 3)

    // The first call left before the write
    const calls = log.filter(entry => entry !== 'replicated')
    deepStrictEqual(calls[0], { call: 'child', committed: false, replicated: 0 })
    deepStrictEqual(calls[1], expected('child.ping'))
  })

  test(`calls through service bindings wait for the output gate (${storage} storage)`, async t => {
    const { instance, log } = await createCaller(t, { replicated })

    strictEqual(await instance.call('callService', [4]), 4)
    deepStrictEqual(log.filter(entry => entry !== 'replicated'), [expected('service.ping')])

    log.length = 0
    strictEqual(await instance.call('callServiceProperty', [5]), 5)
    deepStrictEqual(log.filter(entry => entry !== 'replicated'), [expected('service.child.ping')])
  })
}

test('calls made by a Durable Object whose storage failed are rejected', async t => {
  const { instance, log } = await createCaller(t)

  const { promise, resolve } = Promise.withResolvers()
  const call = instance.call('callLater', [promise])
  const failure = new Error('The storage failed.')

  await sleep(10)
  instance.fail(failure)
  resolve()

  await rejects(call, failure)
  deepStrictEqual(log, [])
})

test('calls made outside of Durable Objects are not gated', async t => {
  const { log } = await createCaller(t)
  const namespace = new DurableObjectNamespace({ router: createRouter(() => log.push('ping')), application: 'app', className: 'Other', key })

  strictEqual(await namespace.getByName('other').ping(6), 6)
  deepStrictEqual(log, ['ping'])
})
