import { deepStrictEqual, strictEqual } from 'node:assert'
import { createHash } from 'node:crypto'
import { test } from 'node:test'
import { request } from 'undici'
import { createRuntime } from './helper.js'
import { isolatedBucketUrl, skip } from './r2-helper.js'

async function createR2Runtime (t) {
  process.env.PLT_TESTS_R2_URL = await isolatedBucketUrl()
  return createRuntime(t, 'r2')
}

test('Workers use R2 buckets', { skip }, async t => {
  const { url } = await createR2Runtime(t)
  const md5 = createHash('md5').update('hello R2').digest('hex')

  {
    const { statusCode, headers, body } = await request(`${url}/docs/hello.txt`, {
      method: 'PUT',
      headers: { 'content-type': 'text/plain', 'cache-control': 'max-age=3600', 'x-user': 'matteo' },
      body: 'hello R2'
    })

    strictEqual(statusCode, 200)
    strictEqual(headers.etag, `"${md5}"`)
    deepStrictEqual(await body.json(), { key: 'docs/hello.txt', size: 8, etag: md5 })
  }

  {
    const { statusCode, headers, body } = await request(`${url}/docs/hello.txt`)
    strictEqual(statusCode, 200)
    strictEqual(headers['content-type'], 'text/plain')
    strictEqual(headers['cache-control'], 'max-age=3600')
    strictEqual(headers['x-uploaded-by'], 'matteo')
    strictEqual(headers.etag, `"${md5}"`)
    strictEqual(await body.text(), 'hello R2')
  }

  {
    const { statusCode, headers, body } = await request(`${url}/docs/hello.txt`, { headers: { range: 'bytes=6-' } })
    strictEqual(statusCode, 206)
    strictEqual(headers['content-range'], 'bytes 6-7/8')
    strictEqual(await body.text(), 'R2')
  }

  {
    const { statusCode, body } = await request(`${url}/docs/hello.txt`, { headers: { 'if-none-match': `"${md5}"` } })
    strictEqual(statusCode, 304)
    await body.dump()
  }

  {
    const { statusCode, body } = await request(`${url}/docs/hello.txt`, { headers: { 'if-match': '"other"' } })
    strictEqual(statusCode, 412)
    await body.dump()
  }

  // Conditional writes from the headers of the request
  {
    const { statusCode, body } = await request(`${url}/docs/hello.txt`, { method: 'PUT', headers: { 'if-none-match': '*' }, body: 'again' })
    strictEqual(statusCode, 412)
    await body.dump()
  }

  {
    const { statusCode, body } = await request(`${url}/docs/hello.txt`, { method: 'PUT', headers: { 'if-match': `"${md5}"` }, body: 'updated' })
    strictEqual(statusCode, 200)
    strictEqual((await body.json()).size, 7)
  }

  await request(`${url}/docs/other.txt`, { method: 'PUT', body: 'other' }).then(({ body }) => body.dump())
  await request(`${url}/root.txt`, { method: 'PUT', body: 'root' }).then(({ body }) => body.dump())

  {
    const { body } = await request(`${url}/?list&delimiter=/`)
    deepStrictEqual(await body.json(), { keys: ['root.txt'], prefixes: ['docs/'], metadata: [{ uploadedBy: 'anonymous' }], truncated: false })
  }

  {
    const { body } = await request(`${url}/big.bin?multipart=${5 * 1024 * 1024}`, { method: 'POST', headers: { 'content-type': 'application/octet-stream' } })
    const { size, etag } = await body.json()
    strictEqual(size, 10 * 1024 * 1024)
    strictEqual(etag.endsWith('-2'), true)
  }

  {
    const { statusCode, headers, body } = await request(`${url}/big.bin`, { headers: { range: 'bytes=5242878-5242881' } })
    strictEqual(statusCode, 206)
    strictEqual(headers['content-type'], 'application/octet-stream')
    strictEqual(await body.text(), 'aabb')
  }

  {
    const { statusCode, body } = await request(`${url}/docs/hello.txt,docs/other.txt`, { method: 'DELETE' })
    strictEqual(statusCode, 204)
    await body.dump()
  }

  {
    const { body } = await request(`${url}/?list&prefix=docs/`)
    deepStrictEqual((await body.json()).keys, [])
  }

  {
    const { statusCode, body } = await request(`${url}/docs/hello.txt`)
    strictEqual(statusCode, 404)
    await body.dump()
  }
})
