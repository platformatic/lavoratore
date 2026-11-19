import { deepStrictEqual, ok, rejects, strictEqual } from 'node:assert'
import { createHash } from 'node:crypto'
import { once } from 'node:events'
import { createServer } from 'node:http'
import { test } from 'node:test'
import { createTarget, kConditionalWritesUnsupported } from '../lib/targets.js'

// A minimal S3: PUT, GET, HEAD and DELETE of objects, in memory. enforce chooses the conditional headers it obeys,
// the others being accepted and ignored, as some S3-compatible stores do.
async function startStore (t, enforce = { ifNoneMatch: true, ifMatch: true }) {
  const objects = new Map()
  const requests = []

  const server = createServer(async (req, res) => {
    const key = decodeURIComponent(new URL(req.url, 'http://store').pathname.slice(1))
    const chunks = []
    for await (const chunk of req) chunks.push(chunk)
    const body = Buffer.concat(chunks)
    const current = objects.get(key)
    requests.push({ method: req.method, key, ifNoneMatch: req.headers['if-none-match'] ?? null, ifMatch: req.headers['if-match'] ?? null })

    const fail = (status, code) => {
      res.writeHead(status, { 'content-type': 'application/xml' })
      res.end(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>${code}</Code><Message>${code}</Message></Error>`)
    }

    if (req.method === 'PUT') {
      if (enforce.ifNoneMatch && req.headers['if-none-match'] === '*' && current) return fail(412, 'PreconditionFailed')
      if (enforce.ifMatch && req.headers['if-match'] && req.headers['if-match'] !== current?.etag) return fail(412, 'PreconditionFailed')

      const etag = `"${createHash('md5').update(body).digest('hex')}"`
      objects.set(key, { body, etag })
      res.writeHead(200, { etag })
      return res.end()
    }

    if (req.method === 'DELETE') {
      objects.delete(key)
      res.writeHead(204)
      return res.end()
    }

    if (!current) return fail(404, 'NoSuchKey')

    res.writeHead(200, { etag: current.etag, 'content-length': current.body.length })
    res.end(req.method === 'HEAD' ? undefined : current.body)
  }).listen(0, '127.0.0.1')

  await once(server, 'listening')
  t.after(() => server.close())

  process.env.AWS_ACCESS_KEY_ID ??= 'test'
  process.env.AWS_SECRET_ACCESS_KEY ??= 'test'

  const url = `s3://bucket/replicas?endpoint=${encodeURIComponent(`http://127.0.0.1:${server.address().port}`)}&region=us-east-1&forcePathStyle=true`
  return { url, objects, requests }
}

function keysOf (store) {
  return [...store.objects.keys()].map(key => key.replace(/^bucket\//, ''))
}

test('an S3 store which enforces conditional writes is accepted, and probed once', async t => {
  const store = await startStore(t)
  const target = createTarget(store.url)
  t.after(() => target.close())

  await target.init()

  // The probe is created, refused twice and removed
  const probes = store.requests.filter(request => request.key.includes('/.lavoratore/probes/'))
  deepStrictEqual(probes.map(request => [request.method, request.ifNoneMatch, request.ifMatch !== null]), [
    ['PUT', '*', false],
    ['PUT', '*', false],
    ['PUT', null, true],
    ['DELETE', null, false]
  ])
  deepStrictEqual(keysOf(store), [])

  // Not again, by the next init or by a write
  const before = store.requests.length
  await target.init()
  strictEqual(await target.commitCatalog('app', { version: 1 }, null), true)
  strictEqual(store.requests.slice(before).filter(request => request.key.includes('/probes/')).length, 0)
  deepStrictEqual(keysOf(store), ['replicas/.lavoratore/catalog/app.json'])
})

for (const [name, enforce, header] of [
  ['If-None-Match', { ifNoneMatch: false, ifMatch: true }, /If-None-Match/],
  ['If-Match', { ifNoneMatch: true, ifMatch: false }, /If-Match/],
  ['any condition', { ifNoneMatch: false, ifMatch: false }, /If-None-Match/]
]) {
  test(`an S3 store which ignores ${name} is refused, and nothing is written to it`, async t => {
    const store = await startStore(t, enforce)
    const target = createTarget(store.url)
    t.after(() => target.close())

    await rejects(target.init(), err => {
      strictEqual(err.code, kConditionalWritesUnsupported)
      ok(header.test(err.message), err.message)
      ok(/127\.0\.0\.1/.test(err.message) && /"bucket"/.test(err.message), err.message)
      return true
    })

    // The probe is removed, and the verdict stays: the writes which depend on the conditions are refused too
    deepStrictEqual(keysOf(store), [])
    await rejects(target.commitCatalog('app', { version: 1 }, null), { code: kConditionalWritesUnsupported })
    await rejects(target.claimGeneration('app/ns/id/', 1n), { code: kConditionalWritesUnsupported })
    await rejects(target.deleteNamespace('app/ns/', 'tag'), { code: kConditionalWritesUnsupported })
    deepStrictEqual(keysOf(store), [])
  })
}

test('a reader writes nothing, and the store is probed by its first write', async t => {
  const store = await startStore(t, { ifNoneMatch: false, ifMatch: false })
  const target = createTarget(store.url)
  t.after(() => target.close())

  await target.init({ verify: false })
  deepStrictEqual(await target.loadCatalog('app'), { document: null, version: null })
  strictEqual(store.requests.filter(request => request.method !== 'GET').length, 0)

  await rejects(target.commitCatalog('app', { version: 1 }, null), { code: kConditionalWritesUnsupported })
})

test('a store which cannot be reached is not taken for one which ignores the conditions, and is probed again', async t => {
  const store = await startStore(t)
  const unreachable = createTarget(store.url.replace(/127\.0\.0\.1%3A\d+/, '127.0.0.1%3A1'))
  t.after(() => unreachable.close())

  await rejects(unreachable.init(), err => err.code !== kConditionalWritesUnsupported)
  await rejects(unreachable.init(), err => err.code !== kConditionalWritesUnsupported)
})
