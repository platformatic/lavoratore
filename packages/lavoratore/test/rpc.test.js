import { deepStrictEqual, strictEqual } from 'node:assert'
import { test } from 'node:test'
import { request } from 'undici'
import { createRuntime } from './helper.js'

async function getJSON (url, path) {
  const { statusCode, body } = await request(url + path)
  strictEqual(statusCode, 200)
  return body.json()
}

test('supports capnweb RPC calls between applications via service bindings', async t => {
  const { runtime, url } = await createRuntime(t, 'rpc')

  deepStrictEqual(await getJSON(url, '/add'), { result: 5 })
  deepStrictEqual(await getJSON(url, '/env'), { greeting: 'hello from calc' })
  deepStrictEqual(await getJSON(url, '/stub'), { value: 12 })
  deepStrictEqual(await getJSON(url, '/pipeline'), { value: 42 })
  deepStrictEqual(await getJSON(url, '/callback'), { values: [2, 4, 6] })
  deepStrictEqual(await getJSON(url, '/named'), { name: 'admin' })
  deepStrictEqual(await getJSON(url, '/error'), { name: 'TypeError', message: 'calculation failed' })
  deepStrictEqual(await getJSON(url, '/missing'), { failed: true })

  {
    const { statusCode, body } = await request(url + '/fetch')
    strictEqual(statusCode, 200)
    strictEqual(await body.text(), 'fetched /hello')
  }

  // Sessions are re-established when the remote application is restarted
  await runtime.restartApplication('calc')
  deepStrictEqual(await getJSON(url, '/add'), { result: 5 })
})
