import { deepStrictEqual, strictEqual } from 'node:assert'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { request } from 'undici'
import { createRuntime } from './helper.js'

async function getJSON (url, path) {
  const { statusCode, body } = await request(url + path)
  strictEqual(statusCode, 200)
  return body.json()
}

test('creates dynamic Workers via the Worker Loader binding', async t => {
  const { url } = await createRuntime(t, 'loader')

  // load() always creates a new Worker
  deepStrictEqual(await getJSON(url, '/load'), { count: 1 })
  deepStrictEqual(await getJSON(url, '/load'), { count: 1 })

  // get() reuses the Worker with the same ID and loads the code once
  deepStrictEqual(await getJSON(url, '/get'), { count: 1, loads: 1 })
  deepStrictEqual(await getJSON(url, '/get'), { count: 2, loads: 1 })

  // Idle Workers are stopped, so the code is loaded again
  await sleep(1000)
  deepStrictEqual(await getJSON(url, '/get'), { count: 1, loads: 2 })

  {
    const { statusCode, body } = await request(url + '/fetch')
    strictEqual(statusCode, 200)
    strictEqual(await body.text(), 'dynamic POST /path')
  }

  deepStrictEqual(await getJSON(url, '/rpc'), {
    sum: 5,
    counter: 1,
    named: 'hi from host',
    modules: { double: 42, message: 'hello text', config: { enabled: true }, legacy: 'commonjs' }
  })

  deepStrictEqual(await getJSON(url, '/bindings'), {
    name: 'dynamic',
    greeting: 'Hello, Alice!',
    sum: 3,
    calc: 'calc /hello'
  })

  deepStrictEqual(await getJSON(url, '/outbound'), {
    inherit: 'calc /mesh',
    blocked: 'error: This Worker is not allowed to access the network.',
    custom: 'Intercepted for Bob'
  })

  deepStrictEqual(await getJSON(url, '/error'), { error: 'cannot load code' })
})
