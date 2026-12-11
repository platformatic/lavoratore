import { deepStrictEqual, ok, rejects, strictEqual } from 'node:assert'
import { createHash, randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { createServer } from 'node:http'
import { test } from 'node:test'
import * as targets from '../lib/targets.js'
import { createTarget, kConditionalWritesUnsupported } from '../lib/targets.js'

// Single PUTs and multipart completions can enforce different preconditions.
async function startStore (t, enforce = { ifNoneMatch: true, ifMatch: true }, multipart = enforce) {
  const objects = new Map()
  const requests = []
  const uploads = new Map()

  const server = createServer(async (req, res) => {
    const url = new URL(req.url, 'http://store')
    const key = decodeURIComponent(url.pathname.slice(1))
    const uploadId = url.searchParams.get('uploadId')
    const chunks = []
    for await (const chunk of req) chunks.push(chunk)
    const body = Buffer.concat(chunks)
    const current = objects.get(key)
    requests.push({ method: req.method, key, uploadId, ifNoneMatch: req.headers['if-none-match'] ?? null, ifMatch: req.headers['if-match'] ?? null })

    const fail = (status, code) => {
      res.writeHead(status, { 'content-type': 'application/xml' })
      res.end(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>${code}</Code><Message>${code}</Message></Error>`)
    }

    const xml = data => {
      res.writeHead(200, { 'content-type': 'application/xml' })
      res.end(data)
    }

    if (req.method === 'POST' && url.searchParams.has('uploads')) {
      const id = randomUUID()
      uploads.set(id, null)
      return xml(`<InitiateMultipartUploadResult><UploadId>${id}</UploadId></InitiateMultipartUploadResult>`)
    }

    if (uploadId && !uploads.has(uploadId)) return fail(404, 'NoSuchUpload')

    if (uploadId && req.method === 'PUT') {
      uploads.set(uploadId, body)
      res.writeHead(200, { etag: '"part"' })
      return res.end()
    }

    if (uploadId && req.method === 'DELETE') {
      uploads.delete(uploadId)
      res.writeHead(204)
      return res.end()
    }

    if (req.method === 'PUT' || (uploadId && req.method === 'POST')) {
      const rules = uploadId ? multipart : enforce
      if (rules.ifNoneMatch && req.headers['if-none-match'] === '*' && current) return fail(412, 'PreconditionFailed')
      if (rules.ifMatch && req.headers['if-match'] && req.headers['if-match'] !== current?.etag) return fail(412, 'PreconditionFailed')

      const data = uploadId ? uploads.get(uploadId) : body
      const etag = `"${createHash('md5').update(data).digest('hex')}"`
      objects.set(key, { body: data, etag })
      if (uploadId) {
        uploads.delete(uploadId)
        return xml(`<CompleteMultipartUploadResult><ETag>${etag}</ETag></CompleteMultipartUploadResult>`)
      }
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
  return { url, objects, requests, uploads }
}

function keysOf (store) {
  return [...store.objects.keys()].map(key => key.replace(/^bucket\//, ''))
}

test('the module of the targets exports its targets, and no helper of theirs', () => {
  deepStrictEqual(Object.keys(targets).sort(), [
    'PostgresTarget',
    'S3Target',
    'createTarget',
    'defaultTablePrefix',
    'findStored',
    'kConditionalWritesUnsupported',
    'kGenerationSuperseded',
    'parseReplicaUrl',
    'readUpTo',
    'superseded',
    'tombstoneGeneration'
  ])
  strictEqual(typeof targets.PostgresTarget, 'function')
  strictEqual(targets.initialized, undefined)
})

test('an S3 store which enforces conditional writes is accepted, and probed once', async t => {
  const store = await startStore(t)
  const target = createTarget(store.url)
  t.after(() => target.close())

  await target.init()

  // Both operations must refuse a second create and a stale overwrite.
  const probes = store.requests.filter(request => request.key.includes('/.lavoratore/probes/'))
  const conditional = probes.filter(request => request.ifNoneMatch || request.ifMatch).map(request => [request.method, request.ifNoneMatch, request.ifMatch !== null])

  // The object is created first, then the four checks run together, in any order
  deepStrictEqual(conditional[0], ['PUT', '*', false])
  deepStrictEqual(conditional.slice(1).map(request => request.join()).sort(), [
    ['POST', '*', false],
    ['POST', null, true],
    ['PUT', '*', false],
    ['PUT', null, true]
  ].map(request => request.join()).sort())
  strictEqual(store.uploads.size, 0)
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

for (const [header, multipart] of [
  ['If-None-Match', { ifNoneMatch: false, ifMatch: true }],
  ['If-Match', { ifNoneMatch: true, ifMatch: false }]
]) {
  test(`a store enforcing PUT but ignoring multipart ${header} is refused`, async t => {
    const store = await startStore(t, undefined, multipart)
    const target = createTarget(store.url)
    t.after(() => target.close())

    await rejects(target.init(), { code: kConditionalWritesUnsupported, message: new RegExp(`${header} on CompleteMultipartUpload`) })
    strictEqual(store.uploads.size, 0)
    deepStrictEqual(keysOf(store), [])
  })
}

test('a client of a store which was initialized asks nothing to be initialized itself', async t => {
  const store = await startStore(t)
  const target = createTarget(store.url)
  t.after(() => target.close())

  await target.init()
  const asked = store.requests.length

  await target.createClient('app/ns/id').init()
  await target.createClient('app/ns/id', { generation: 1 }).init()
  strictEqual(store.requests.length, asked)
})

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
