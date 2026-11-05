import { ListObjectsV2Command, S3Client } from '@aws-sdk/client-s3'
import { deepStrictEqual, ok, rejects, strictEqual, throws } from 'node:assert'
import { createHash } from 'node:crypto'
import { test } from 'node:test'
import { createR2Bindings, parseR2BucketUrl, resolveR2Buckets } from '../lib/r2/config.js'
import { parseConditional, testConditional } from '../lib/r2/options.js'
import { isolatedBucketUrl, skip } from './r2-helper.js'

const MiB = 1024 * 1024

async function createBucket (t) {
  const url = await isolatedBucketUrl()
  const r2 = createR2Bindings({ BUCKET: parseR2BucketUrl('BUCKET', url) })
  t.after(() => r2.close())
  return { bucket: r2.bindings.BUCKET, url }
}

function md5 (value) {
  return createHash('md5').update(value).digest('hex')
}

function sha256 (value) {
  return createHash('sha256').update(value).digest('hex')
}

test('parses the URLs of R2 buckets', () => {
  deepStrictEqual(parseR2BucketUrl('A', 's3://bucket/some/prefix/?region=eu-west-1'), {
    bucket: 'bucket',
    prefix: 'some/prefix',
    region: 'eu-west-1',
    endpoint: undefined,
    forcePathStyle: false
  })

  deepStrictEqual(parseR2BucketUrl('A', 's3://bucket?endpoint=http://127.0.0.1:9000&region=local'), {
    bucket: 'bucket',
    prefix: '',
    region: 'local',
    endpoint: 'http://127.0.0.1:9000',
    forcePathStyle: true
  })

  strictEqual(parseR2BucketUrl('A', 's3://bucket?endpoint=https://store.example.com&forcePathStyle=false').forcePathStyle, false)
  throws(() => parseR2BucketUrl('A', 's3://key:secret@bucket/prefix'), /cannot contain credentials/)
  throws(() => parseR2BucketUrl('A', 'https://bucket/prefix'), /must be an S3 URL/)
  throws(() => parseR2BucketUrl('A', 'not a url'), /must be an S3 URL/)
})

test('merges the R2 buckets of the Wrangler configuration file and of the options', () => {
  const buckets = resolveR2Buckets(
    [
      { binding: 'ASSETS', bucket_name: 'assets' },
      { binding: 'UPLOADS', bucket_name: 'uploads' }
    ],
    { UPLOADS: 's3://local-uploads/dev?endpoint=http://127.0.0.1:9000', EXTRA: 's3://extra' }
  )

  deepStrictEqual(Object.keys(buckets), ['ASSETS', 'UPLOADS', 'EXTRA'])
  strictEqual(buckets.ASSETS.bucket, 'assets')
  strictEqual(buckets.UPLOADS.bucket, 'local-uploads')
  strictEqual(buckets.UPLOADS.prefix, 'dev')
  strictEqual(buckets.EXTRA.bucket, 'extra')
  throws(() => resolveR2Buckets([{ binding: 'X' }]), /has no "bucket_name"/)
})

test('evaluates conditionals as R2', () => {
  const object = { etag: 'abc', uploaded: new Date('2026-01-01T00:00:10.500Z') }

  strictEqual(testConditional(parseConditional({ etagMatches: 'abc' }), object), true)
  strictEqual(testConditional(parseConditional({ etagMatches: 'def' }), object), false)
  strictEqual(testConditional(parseConditional({ etagMatches: '*' }), object), true)
  strictEqual(testConditional(parseConditional({ etagMatches: '*' }), undefined), false)
  strictEqual(testConditional(parseConditional({ etagDoesNotMatch: '*' }), undefined), true)
  strictEqual(testConditional(parseConditional({ etagDoesNotMatch: 'abc' }), object), false)
  strictEqual(testConditional(parseConditional({ uploadedBefore: new Date('2026-01-01T00:00:11Z') }), object), true)
  strictEqual(testConditional(parseConditional({ uploadedAfter: new Date('2026-01-01T00:00:10Z') }), object), true)
  strictEqual(
    testConditional(parseConditional({ uploadedAfter: new Date('2026-01-01T00:00:10Z'), secondsGranularity: true }), object),
    false
  )

  // As in RFC 7232, If-None-Match takes precedence over If-Modified-Since, and If-Match over If-Unmodified-Since
  strictEqual(testConditional(parseConditional({ etagDoesNotMatch: 'def', uploadedAfter: new Date('2027-01-01') }), object), true)
  strictEqual(testConditional(parseConditional({ etagMatches: 'abc', uploadedBefore: new Date('2025-01-01') }), object), true)

  const headers = new Headers({ 'if-match': 'W/"abc", "def"', 'if-none-match': '"xyz"' })
  deepStrictEqual(parseConditional(headers).etagMatches, [{ type: 'weak', value: 'abc' }, { type: 'strong', value: 'def' }])
  strictEqual(testConditional(parseConditional(new Headers({ 'if-match': 'W/"abc"' })), object), false)
  strictEqual(testConditional(parseConditional(new Headers({ 'if-none-match': 'W/"abc"' })), object), false)
  strictEqual(testConditional(parseConditional(new Headers({ 'if-match': '"abc"' })), object), true)
  strictEqual(
    testConditional(parseConditional(new Headers({ 'if-modified-since': new Date('2026-01-01T00:00:10Z').toUTCString() })), object),
    false
  )

  throws(() => parseConditional({ etagMatches: '"abc"' }), /should not be wrapped in quotes/)
  throws(() => parseConditional(new Headers({ 'if-match': '"abc' })), /Unclosed double quote/)
  throws(() => parseConditional(new Headers({ 'if-match': 'abc' })), /Invalid ETag in if-match header/)
  strictEqual(parseConditional({}), null)
})

test('puts, gets and heads objects', { skip }, async t => {
  const { bucket } = await createBucket(t)

  strictEqual(await bucket.head('missing'), null)
  strictEqual(await bucket.get('missing'), null)

  const put = await bucket.put('greeting.txt', 'hello world', {
    httpMetadata: { contentType: 'text/plain', cacheControl: 'max-age=60', cacheExpiry: new Date('2030-01-01T00:00:00Z') },
    customMetadata: { Author: 'Matteo', città: 'Forlì' }
  })

  strictEqual(put.key, 'greeting.txt')
  strictEqual(put.size, 11)
  strictEqual(put.etag, md5('hello world'))
  strictEqual(put.httpEtag, `"${md5('hello world')}"`)
  strictEqual(put.storageClass, 'Standard')
  ok(put.uploaded instanceof Date)
  ok(Math.abs(put.uploaded.getTime() - Date.now()) < 60000)
  strictEqual(typeof put.version, 'string')
  deepStrictEqual(put.checksums.toJSON(), { md5: md5('hello world') })
  ok(put.checksums.md5 instanceof ArrayBuffer)
  deepStrictEqual(put.customMetadata, { Author: 'Matteo', città: 'Forlì' })
  strictEqual('body' in put, false)

  const head = await bucket.head('greeting.txt')
  strictEqual(head.etag, put.etag)
  strictEqual(head.version, put.version)
  strictEqual(head.uploaded.getTime(), put.uploaded.getTime())
  strictEqual(head.size, 11)
  deepStrictEqual(head.httpMetadata, {
    contentType: 'text/plain',
    cacheControl: 'max-age=60',
    cacheExpiry: new Date('2030-01-01T00:00:00Z')
  })
  deepStrictEqual(head.customMetadata, { Author: 'Matteo', città: 'Forlì' })
  deepStrictEqual(head.range, { offset: 0, length: 11 })

  const headers = new Headers()
  head.writeHttpMetadata(headers)
  strictEqual(headers.get('content-type'), 'text/plain')
  strictEqual(headers.get('cache-control'), 'max-age=60')
  strictEqual(headers.get('expires'), 'Tue, 01 Jan 2030 00:00:00 GMT')

  const object = await bucket.get('greeting.txt')
  strictEqual(object.bodyUsed, false)
  strictEqual(await object.text(), 'hello world')
  strictEqual(object.bodyUsed, true)
  strictEqual(object.version, put.version)
  deepStrictEqual(object.range, { offset: 0, length: 11 })
  strictEqual(Object.prototype.toString.call(object), '[object R2ObjectBody]')

  const blob = await (await bucket.get('greeting.txt')).blob()
  strictEqual(blob.type, 'text/plain')
  strictEqual(await blob.text(), 'hello world')

  const bytes = await (await bucket.get('greeting.txt')).bytes()
  ok(bytes instanceof Uint8Array)
  strictEqual(Buffer.from(bytes).toString(), 'hello world')

  const buffer = await (await bucket.get('greeting.txt')).arrayBuffer()
  strictEqual(Buffer.from(buffer).toString(), 'hello world')

  const chunks = []
  for await (const chunk of (await bucket.get('greeting.txt')).body) {
    chunks.push(chunk)
  }
  strictEqual(Buffer.concat(chunks).toString(), 'hello world')

  await bucket.put('data.json', JSON.stringify({ answer: 42 }))
  const json = await bucket.get('data.json')
  deepStrictEqual(await json.json(), { answer: 42 })

  // No content type is returned when none was set, as on Cloudflare
  deepStrictEqual(json.httpMetadata, {})
  deepStrictEqual(json.customMetadata, {})
  strictEqual((await (await bucket.get('data.json')).blob()).type, '')
})

test('puts all the types of values', { skip }, async t => {
  const { bucket } = await createBucket(t)
  const values = {
    string: 'value',
    buffer: new TextEncoder().encode('value').buffer,
    view: new TextEncoder().encode('xvaluex').subarray(1, 6),
    blob: new Blob(['val', 'ue']),
    stream: new Blob(['value']).stream()
  }

  for (const [key, value] of Object.entries(values)) {
    const object = await bucket.put(key, value)
    strictEqual(object.size, 5, key)
    strictEqual(await (await bucket.get(key)).text(), 'value', key)
  }

  const empty = await bucket.put('empty', null)
  strictEqual(empty.size, 0)
  strictEqual(await (await bucket.get('empty')).text(), '')
  deepStrictEqual((await bucket.get('empty')).range, { offset: 0, length: 0 })

  await rejects(bucket.put('invalid', 42), TypeError)
})

test('stores HTTP metadata from Headers', { skip }, async t => {
  const { bucket } = await createBucket(t)
  const headers = new Headers({
    'content-type': 'application/json',
    'content-language': 'it',
    'content-disposition': 'attachment; filename="a.json"',
    'content-encoding': 'identity',
    'cache-control': 'no-cache',
    expires: 'Wed, 01 Jan 2031 00:00:00 GMT',
    'x-other': 'ignored'
  })

  const put = await bucket.put('a.json', '{}', { httpMetadata: headers })
  const expected = {
    contentType: 'application/json',
    contentLanguage: 'it',
    contentDisposition: 'attachment; filename="a.json"',
    contentEncoding: 'identity',
    cacheControl: 'no-cache',
    cacheExpiry: new Date('2031-01-01T00:00:00Z')
  }

  deepStrictEqual(put.httpMetadata, expected)
  deepStrictEqual((await bucket.head('a.json')).httpMetadata, expected)

  const response = new Headers()
  ;(await bucket.get('a.json')).writeHttpMetadata(response)
  deepStrictEqual(Object.fromEntries(response), {
    'cache-control': 'no-cache',
    'content-disposition': 'attachment; filename="a.json"',
    'content-encoding': 'identity',
    'content-language': 'it',
    'content-type': 'application/json',
    expires: 'Wed, 01 Jan 2031 00:00:00 GMT'
  })
})

test('gets ranges', { skip }, async t => {
  const { bucket } = await createBucket(t)
  await bucket.put('digits', '0123456789')

  const cases = [
    [{ offset: 2, length: 3 }, '234', { offset: 2, length: 3 }],
    [{ offset: 7 }, '789', { offset: 7, length: 3 }],
    [{ length: 4 }, '0123', { offset: 0, length: 4 }],
    [{ suffix: 3 }, '789', { offset: 7, length: 3 }],
    [{ suffix: 20 }, '0123456789', { offset: 0, length: 10 }],
    [{ offset: 8, length: 10 }, '89', { offset: 8, length: 2 }],
    [new Headers({ range: 'bytes=1-3' }), '123', { offset: 1, length: 3 }],
    [new Headers({ range: 'bytes=-2' }), '89', { offset: 8, length: 2 }],
    [new Headers({ range: 'bytes=5-' }), '56789', { offset: 5, length: 5 }],
    // Multiple ranges are not supported, the whole object is returned
    [new Headers({ range: 'bytes=0-1, 3-4' }), '0123456789', { offset: 0, length: 10 }],
    [new Headers(), '0123456789', { offset: 0, length: 10 }]
  ]

  for (const [range, text, expected] of cases) {
    const object = await bucket.get('digits', { range })
    strictEqual(await object.text(), text, JSON.stringify(range))
    deepStrictEqual(object.range, expected, JSON.stringify(range))
    strictEqual(object.size, 10)
  }

  await rejects(bucket.get('digits', { range: { offset: 10 } }), { message: 'get: The requested range is not satisfiable (10039)' })
  await rejects(bucket.get('digits', { range: { offset: 20, length: 1 } }), /\(10039\)/)
  await rejects(bucket.get('digits', { range: { suffix: 0 } }), /\(10039\)/)
  await rejects(bucket.get('digits', { range: { offset: 0, length: 0 } }), /\(10039\)/)
  await rejects(bucket.get('digits', { range: { offset: -1 } }), RangeError)
  await rejects(bucket.get('digits', { range: { offset: 1.5 } }), RangeError)
  await rejects(bucket.get('digits', { range: { suffix: 1, offset: 1 } }), { name: 'TypeError', message: 'Suffix is incompatible with offset.' })
  strictEqual(await bucket.get('missing', { range: { offset: 1 } }), null)
})

test('gets objects conditionally', { skip }, async t => {
  const { bucket } = await createBucket(t)
  const { etag, uploaded } = await bucket.put('key', 'value', { httpMetadata: { contentType: 'text/plain' }, customMetadata: { a: 'b' } })
  const before = new Date(uploaded.getTime() - 60000)
  const after = new Date(uploaded.getTime() + 60000)

  const passing = [
    { etagMatches: etag },
    { etagMatches: '*' },
    { etagDoesNotMatch: 'other' },
    { uploadedBefore: after },
    { uploadedAfter: before },
    new Headers({ 'if-match': `"${etag}"` }),
    new Headers({ 'if-none-match': '"other"' }),
    new Headers({ 'if-modified-since': before.toUTCString() })
  ]

  for (const onlyIf of passing) {
    const object = await bucket.get('key', { onlyIf })
    strictEqual(await object.text(), 'value', JSON.stringify(onlyIf))
  }

  const failing = [
    { etagMatches: 'other' },
    { etagDoesNotMatch: etag },
    { etagDoesNotMatch: '*' },
    { uploadedBefore: before },
    { uploadedAfter: after },
    new Headers({ 'if-none-match': `"${etag}"` }),
    new Headers({ 'if-none-match': `W/"${etag}"` }),
    new Headers({ 'if-match': '"other"' }),
    new Headers({ 'if-modified-since': uploaded.toUTCString() })
  ]

  for (const onlyIf of failing) {
    const object = await bucket.get('key', { onlyIf })

    // The object is returned without its body
    strictEqual('body' in object, false, JSON.stringify(onlyIf))
    strictEqual(object.etag, etag)
    deepStrictEqual(object.httpMetadata, { contentType: 'text/plain' })
    deepStrictEqual(object.customMetadata, { a: 'b' })
  }

  strictEqual(await bucket.get('missing', { onlyIf: { etagDoesNotMatch: 'x' } }), null)

  // Conditionals and ranges together
  const range = await bucket.get('key', { onlyIf: { etagMatches: etag }, range: { offset: 1, length: 2 } })
  strictEqual(await range.text(), 'al')

  await rejects(bucket.get('key', { onlyIf: { etagMatches: `"${etag}"` } }), {
    name: 'TypeError',
    message: `Conditional ETag should not be wrapped in quotes ("${etag}").`
  })
})

test('puts objects conditionally', { skip }, async t => {
  const { bucket } = await createBucket(t)

  strictEqual(await bucket.put('key', 'first', { onlyIf: { etagMatches: 'other' } }), null)
  strictEqual(await bucket.head('key'), null)

  const first = await bucket.put('key', 'first', { onlyIf: { etagDoesNotMatch: '*' } })
  strictEqual(first.size, 5)

  strictEqual(await bucket.put('key', 'second', { onlyIf: { etagDoesNotMatch: '*' } }), null)
  strictEqual(await bucket.put('key', 'second', { onlyIf: { etagMatches: 'other' } }), null)
  strictEqual(await bucket.put('key', 'second', { onlyIf: new Headers({ 'if-match': '"other"' }) }), null)
  strictEqual(await bucket.put('key', 'second', { onlyIf: { uploadedBefore: new Date(first.uploaded.getTime() - 60000) } }), null)
  strictEqual(await (await bucket.get('key')).text(), 'first')

  const second = await bucket.put('key', 'second', { onlyIf: { etagMatches: first.etag } })
  strictEqual(second.etag, md5('second'))

  const third = await bucket.put('key', 'third', { onlyIf: new Headers({ 'if-match': `"${second.etag}"` }) })
  strictEqual(third.etag, md5('third'))
  strictEqual(await (await bucket.get('key')).text(), 'third')

  // Concurrent conditional writes of a new object: only one wins
  const results = await Promise.all(
    Array.from({ length: 5 }, (_, i) => bucket.put('race', `value-${i}`, { onlyIf: { etagDoesNotMatch: '*' } }))
  )
  strictEqual(results.filter(Boolean).length, 1)
})

test('verifies checksums', { skip }, async t => {
  const { bucket } = await createBucket(t)

  const object = await bucket.put('key', 'value', { sha256: sha256('value') })
  deepStrictEqual(object.checksums.toJSON(), { md5: md5('value'), sha256: sha256('value') })
  deepStrictEqual((await bucket.head('key')).checksums.toJSON(), { md5: md5('value'), sha256: sha256('value') })
  deepStrictEqual((await bucket.get('key')).checksums.toJSON(), { md5: md5('value'), sha256: sha256('value') })

  const sha512 = createHash('sha512').update('value').digest()
  const viaBuffer = await bucket.put('buffer', 'value', { sha512: sha512.buffer.slice(sha512.byteOffset, sha512.byteOffset + 64) })
  strictEqual(viaBuffer.checksums.toJSON().sha512, sha512.toString('hex'))

  await bucket.put('md5', 'value', { md5: md5('value') })

  await rejects(bucket.put('key', 'other', { sha256: sha256('value') }), err => {
    ok(err.message.startsWith('put: The SHA-256 checksum you specified did not match what we received.\n'))
    ok(err.message.endsWith('(10037)'))
    return true
  })
  await rejects(bucket.put('key', 'other', { md5: md5('value') }), /\(10037\)$/)
  await rejects(bucket.put('key', 'value', { md5: md5('value'), sha1: 'a'.repeat(40) }), {
    name: 'TypeError',
    message: 'You cannot specify multiple hashing algorithms.'
  })
  await rejects(bucket.put('key', 'value', { sha1: 'abc' }), { name: 'TypeError', message: 'SHA-1 is 40 hex characters, not 3' })
  strictEqual(await (await bucket.get('key')).text(), 'value')
})

test('deletes objects', { skip }, async t => {
  const { bucket } = await createBucket(t)

  for (const key of ['a', 'b', 'c', 'd']) {
    await bucket.put(key, key)
  }

  await bucket.delete('a')
  await bucket.delete('missing')
  strictEqual(await bucket.head('a'), null)

  await bucket.delete(['b', 'c', 'missing'])
  await bucket.delete([])

  const { objects } = await bucket.list()
  deepStrictEqual(objects.map(({ key }) => key), ['d'])
})

test('lists objects', { skip }, async t => {
  const { bucket, url } = await createBucket(t)
  const keys = ['a/1', 'a/2', 'a/b/3', 'b/1', 'c', 'd']

  for (const key of keys) {
    await bucket.put(key, key, { httpMetadata: { contentType: 'text/plain' }, customMetadata: { key } })
  }

  const all = await bucket.list()
  deepStrictEqual(all.objects.map(({ key }) => key), keys)
  strictEqual(all.truncated, false)
  strictEqual(all.cursor, undefined)
  deepStrictEqual(all.delimitedPrefixes, [])

  const [first] = all.objects
  const head = await bucket.head('a/1')
  strictEqual(first.size, 3)
  strictEqual(first.etag, md5('a/1'))
  strictEqual(first.version, head.version)
  strictEqual(first.uploaded.getTime(), head.uploaded.getTime())
  strictEqual(first.httpMetadata, undefined)
  strictEqual(first.customMetadata, undefined)
  throws(() => first.writeHttpMetadata(new Headers()), /Did you forget to add 'httpMetadata' to `include` when listing\?/)

  const delimited = await bucket.list({ delimiter: '/' })
  deepStrictEqual(delimited.objects.map(({ key }) => key), ['c', 'd'])
  deepStrictEqual(delimited.delimitedPrefixes, ['a/', 'b/'])

  const prefixed = await bucket.list({ prefix: 'a/', delimiter: '/' })
  deepStrictEqual(prefixed.objects.map(({ key }) => key), ['a/1', 'a/2'])
  deepStrictEqual(prefixed.delimitedPrefixes, ['a/b/'])

  const after = await bucket.list({ startAfter: 'b/1' })
  deepStrictEqual(after.objects.map(({ key }) => key), ['c', 'd'])

  const listed = []
  let cursor

  do {
    const page = await bucket.list({ limit: 4, cursor })
    ok(page.objects.length <= 4)
    listed.push(...page.objects.map(({ key }) => key))
    cursor = page.truncated ? page.cursor : undefined
    strictEqual(typeof (page.truncated ? page.cursor : ''), 'string')
  } while (cursor)

  deepStrictEqual(listed, keys)

  const included = await bucket.list({ prefix: 'a/', include: ['httpMetadata', 'customMetadata'] })
  deepStrictEqual(included.objects.map(({ httpMetadata }) => httpMetadata), [{ contentType: 'text/plain' }, { contentType: 'text/plain' }, { contentType: 'text/plain' }])
  deepStrictEqual(included.objects.map(({ customMetadata }) => customMetadata), [{ key: 'a/1' }, { key: 'a/2' }, { key: 'a/b/3' }])

  const onlyCustom = await bucket.list({ prefix: 'c', include: ['customMetadata'] })
  strictEqual(onlyCustom.objects[0].httpMetadata, undefined)
  deepStrictEqual(onlyCustom.objects[0].customMetadata, { key: 'c' })

  await rejects(bucket.list({ limit: 0 }), { message: 'list: MaxKeys params must be positive integer <= 1000. (10022)' })
  await rejects(bucket.list({ limit: 1001 }), /\(10022\)/)
  await rejects(bucket.list({ include: ['other'] }), { name: 'RangeError', message: 'Unsupported include value other' })

  // The objects are stored under the prefix of the URL
  const { bucket: name, prefix, region, endpoint, forcePathStyle } = parseR2BucketUrl('BUCKET', url)
  const client = new S3Client({ region, endpoint, forcePathStyle })
  t.after(() => client.destroy())
  const { Contents } = await client.send(new ListObjectsV2Command({ Bucket: name, Prefix: `${prefix}/` }))
  deepStrictEqual(Contents.map(({ Key }) => Key), keys.map(key => `${prefix}/${key}`))
})

test('uploads objects in multiple parts', { skip }, async t => {
  const { bucket } = await createBucket(t)
  const part1 = Buffer.alloc(5 * MiB, 'a')
  const part2 = Buffer.alloc(5 * MiB, 'b')
  const part3 = Buffer.from('the end')

  const upload = await bucket.createMultipartUpload('big', {
    httpMetadata: { contentType: 'application/octet-stream' },
    customMetadata: { Parts: '3' }
  })
  strictEqual(upload.key, 'big')
  strictEqual(typeof upload.uploadId, 'string')

  const uploaded3 = await upload.uploadPart(3, part3)
  const uploaded1 = await upload.uploadPart(1, part1)

  // The upload can be resumed, i.e. by another request
  const resumed = bucket.resumeMultipartUpload('big', upload.uploadId)
  const uploaded2 = await resumed.uploadPart(2, new Blob([part2]).stream())
  deepStrictEqual(uploaded1, { partNumber: 1, etag: md5(part1) })

  const object = await resumed.complete([uploaded1, uploaded2, uploaded3])
  strictEqual(object.key, 'big')
  strictEqual(object.size, 10 * MiB + 7)
  ok(object.etag.endsWith('-3'))
  deepStrictEqual(object.customMetadata, { Parts: '3' })
  deepStrictEqual(object.httpMetadata, { contentType: 'application/octet-stream' })
  deepStrictEqual(object.checksums.toJSON(), {})

  const body = Buffer.from(await (await bucket.get('big')).arrayBuffer())
  ok(body.equals(Buffer.concat([part1, part2, part3])))

  const tail = await bucket.get('big', { range: { suffix: 10 } })
  strictEqual(await tail.text(), 'bbbthe end')

  // Aborting a completed upload succeeds
  await upload.abort()
})

test('validates multipart uploads as R2', { skip }, async t => {
  const { bucket } = await createBucket(t)

  const small = await bucket.createMultipartUpload('small')
  const parts = [await small.uploadPart(1, 'tiny'), await small.uploadPart(2, 'last')]
  await rejects(small.complete(parts), {
    message: 'completeMultipartUpload: Your proposed upload is smaller than the minimum allowed object size. (10011)'
  })

  await rejects(small.complete([{ partNumber: 1, etag: 'wrong' }]), {
    message: 'completeMultipartUpload: One or more of the specified parts could not be found. (10025)'
  })

  // All the parts but the last must have the same size
  const uneven = await bucket.createMultipartUpload('uneven')
  const unevenParts = [
    await uneven.uploadPart(1, Buffer.alloc(5 * MiB)),
    await uneven.uploadPart(2, Buffer.alloc(5 * MiB + 1)),
    await uneven.uploadPart(3, 'x')
  ]
  await rejects(uneven.complete(unevenParts), { message: 'completeMultipartUpload: There was a problem with the multipart upload. (10048)' })
  await uneven.abort()

  // As on Cloudflare, the size of the parts is checked in the order they are passed
  const reordered = await bucket.createMultipartUpload('reordered')
  const reorderedParts = [await reordered.uploadPart(1, Buffer.alloc(5 * MiB)), await reordered.uploadPart(2, 'x')]
  await rejects(reordered.complete(reorderedParts.toReversed()), /\(10011\)/)
  await reordered.abort()

  await rejects(small.uploadPart(0, 'x'), { name: 'TypeError', message: 'Part number must be between 1 and 10000 (inclusive). Actual value was: 0' })
  await rejects(small.uploadPart(10001, 'x'), TypeError)

  // A single part can be smaller than 5 MiB
  const single = await small.complete([parts[0]])
  strictEqual(single.size, 4)
  strictEqual(await (await bucket.get('small')).text(), 'tiny')

  await small.abort()
  await small.abort()

  const aborted = await bucket.createMultipartUpload('aborted')
  await aborted.abort()
  await rejects(aborted.uploadPart(1, 'x'), { message: 'uploadPart: The specified multipart upload does not exist. (10024)' })
  await rejects(bucket.resumeMultipartUpload('aborted', 'missing').uploadPart(1, 'x'), /\(10024\)/)
  await rejects(aborted.complete([]), { message: /^completeMultipartUpload: .*\(10024\)$/ })
})

test('enforces the limits of R2', { skip }, async t => {
  const { bucket } = await createBucket(t)
  const longKey = 'k'.repeat(1025)

  await rejects(bucket.put(longKey, 'x'), { message: 'put: The specified object name is not valid. (10020)' })
  await rejects(bucket.get(longKey), { message: 'get: The specified object name is not valid. (10020)' })
  await rejects(bucket.head(longKey), /\(10020\)/)
  await rejects(bucket.delete([longKey]), /\(10020\)/)
  await rejects(bucket.createMultipartUpload(longKey), /\(10020\)/)

  await rejects(bucket.put('key', 'x', { customMetadata: { key: 'v'.repeat(8192) } }), {
    message: 'put: Your metadata headers exceed the maximum allowed metadata size. (10012)'
  })

  await rejects(bucket.get('key', { ssecKey: 'a'.repeat(64) }), /does not support SSE-C/)
  await rejects(bucket.put('key', 'x', { storageClass: 'Glacier' }), /Unsupported storage class/)
})
