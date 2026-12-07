import { deepStrictEqual, ok, rejects, strictEqual } from 'node:assert'
import { EventEmitter, once } from 'node:events'
import { createServer } from 'node:http'
import { connect } from 'node:net'
import { test } from 'node:test'
import { request } from 'undici'
import { writeResponse } from '../lib/http.js'
import { installWebSocketGlobals } from '../lib/shims/websocket.js'

installWebSocketGlobals()

// A server which answers with the Response the test makes, and tells how writeResponse ended: outcomes has one entry
// for each response, and settled() resolves once the first one is there. unawaited counts the chunks written while
// the response was still waiting for a drain.
async function serve (t, makeResponse) {
  const outcomes = []
  const events = new EventEmitter()
  const writes = { unawaited: 0 }

  function settle (outcome) {
    outcomes.push(outcome)
    events.emit('settled')
  }

  const server = createServer((req, res) => {
    const write = res.write

    res.write = function (...args) {
      if (this.writableNeedDrain) {
        writes.unawaited++
      }

      return write.apply(this, args)
    }

    writeResponse(res, makeResponse(req)).then(() => settle('written'), err => {
      settle(err)
      res.destroy(err)
    })
  })

  async function settled () {
    while (outcomes.length === 0) {
      await once(events, 'settled')
    }
  }

  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  t.after(() => {
    server.closeAllConnections()
    server.close()
  })

  return { url: `http://127.0.0.1:${server.address().port}`, outcomes, settled, writes }
}

test('a body given as a string is written at once, with its length', async t => {
  const { url } = await serve(t, () => new Response('café', { status: 201, headers: { 'x-test': '1' } }))
  const { statusCode, headers, body } = await request(url)

  strictEqual(statusCode, 201)
  strictEqual(headers['content-length'], '5')
  strictEqual(headers['transfer-encoding'], undefined)
  strictEqual(headers['x-test'], '1')
  strictEqual(await body.text(), 'café')
})

test('Response.json() is written with its length, and keeps its status and its headers', async t => {
  const { url } = await serve(t, req => req.url === '/typed'
    ? Response.json({ ok: true }, { status: 202, headers: { 'content-type': 'application/problem+json' } })
    : Response.json({ ok: true, list: [1, 2] }))

  const plain = await request(url)
  strictEqual(plain.statusCode, 200)
  strictEqual(plain.headers['content-type'], 'application/json')
  strictEqual(plain.headers['content-length'], '24')
  deepStrictEqual(await plain.body.json(), { ok: true, list: [1, 2] })

  const typed = await request(url + '/typed')
  strictEqual(typed.statusCode, 202)
  strictEqual(typed.headers['content-type'], 'application/problem+json')
  deepStrictEqual(await typed.body.json(), { ok: true })
})

test('Response.json() refuses what the original refuses', async () => {
  const circular = {}
  circular.self = circular

  ok(Response.json({ a: 1 }) instanceof Response)
  await rejects(async () => Response.json(circular), TypeError)
  await rejects(async () => Response.json(undefined), TypeError)
  await rejects(async () => Response.json({ a: 1 }, { status: 204 }), TypeError)
})

test('Response.json() takes its status, its status text and its headers from a Response', async t => {
  const upstream = new Response('gone', { status: 404, statusText: 'Nowhere', headers: { 'x-upstream': '1' } })
  const { url } = await serve(t, () => Response.json({ error: 'not found' }, upstream))
  const { statusCode, headers, body } = await request(url)

  strictEqual(statusCode, 404)
  strictEqual(headers['x-upstream'], '1')
  deepStrictEqual(await body.json(), { error: 'not found' })

  const response = Response.json({}, upstream)
  strictEqual(response.status, 404)
  strictEqual(response.statusText, 'Nowhere')
})

test('a body which was sent is used: the Response is not read or sent again', async t => {
  const response = new Response('once')
  const { url } = await serve(t, () => response)

  const first = await request(url)
  strictEqual(first.headers['content-length'], '4')
  strictEqual(await first.body.text(), 'once')
  strictEqual(response.bodyUsed, true)
  await rejects(response.text(), TypeError)

  // As a body which was read: nothing is left of it
  const second = await request(url)
  strictEqual(second.headers['content-length'], undefined)
  strictEqual(await second.body.text(), '')
})

test('a body the Worker holds a reader on is not sent from the string it was made of', async t => {
  let reader
  const { url, outcomes } = await serve(t, () => {
    const response = new Response('held')
    reader = response.body.getReader()
    strictEqual(response.bodyUsed, false)
    return response
  })

  await rejects(async () => {
    const { body } = await request(url)
    await body.text()
  })

  strictEqual(outcomes.length, 1)
  ok(outcomes[0] instanceof TypeError)

  // The reader still has the body
  strictEqual(new TextDecoder().decode((await reader.read()).value), 'held')
})

test('a body sent with its length has no transfer coding, whatever the Worker asked for', async t => {
  const { url } = await serve(t, () => new Response('framed', { headers: { 'transfer-encoding': 'chunked', 'x-test': '1' } }))
  const { statusCode, headers, body } = await request(url)

  strictEqual(statusCode, 200)
  strictEqual(headers['content-length'], '6')
  strictEqual(headers['transfer-encoding'], undefined)
  strictEqual(headers['x-test'], '1')
  strictEqual(await body.text(), 'framed')
})

test('Response.json() serializes its data once', () => {
  let calls = 0
  const data = { toJSON () { return { call: ++calls } } }

  ok(Response.json(data) instanceof Response)
  strictEqual(calls, 1)

  // An initializer which is left to the original, which takes null or throws, depending on the version of Node.js:
  // once in the first case, never more than once in the second
  calls = 0
  let response = null

  try {
    response = Response.json(data, null)
  } catch (err) {
    ok(err instanceof TypeError)
  }

  if (response !== null) {
    strictEqual(response.status, 200)
    strictEqual(calls, 1)
  } else {
    ok(calls <= 1)
  }
})

test('a body with trailers is written chunked, from its stream', async t => {
  const { url, outcomes } = await serve(t, () => new Response('with trailers', { headers: { trailer: 'x-checksum' } }))
  const { statusCode, headers, body } = await request(url)

  strictEqual(statusCode, 200)
  strictEqual(headers['transfer-encoding'], 'chunked')
  strictEqual(headers['content-length'], undefined)
  strictEqual(headers.trailer, 'x-checksum')
  strictEqual(await body.text(), 'with trailers')
  deepStrictEqual(outcomes, ['written'])
})

test('a body which was read, a clone and a body which is not a string are written from their stream', async t => {
  const { url } = await serve(t, req => {
    if (req.url === '/clone') {
      return new Response('cloned').clone()
    }

    if (req.url === '/bytes') {
      return new Response(new TextEncoder().encode('bytes'))
    }

    return new Response(new Response('wrapped').body)
  })

  for (const [path, text] of [['/clone', 'cloned'], ['/bytes', 'bytes'], ['/wrapped', 'wrapped']]) {
    const { statusCode, body } = await request(url + path)
    strictEqual(statusCode, 200)
    strictEqual(await body.text(), text)
  }
})

test('a response without a body, and the answer to a HEAD request, have no body', async t => {
  const { url } = await serve(t, req => req.method === 'HEAD' ? new Response('not sent') : new Response(null, { status: 204 }))

  const empty = await request(url)
  strictEqual(empty.statusCode, 204)
  strictEqual(await empty.body.text(), '')

  const head = await request(url, { method: 'HEAD' })
  strictEqual(head.statusCode, 200)
  strictEqual(head.headers['content-length'], '8')
  strictEqual(await head.body.text(), '')
})

test('a stream is written chunk by chunk as it comes, chunked', async t => {
  let release
  const gate = new Promise(resolve => { release = resolve })
  const { url, outcomes } = await serve(t, () => new Response(new ReadableStream({
    async start (controller) {
      controller.enqueue(new TextEncoder().encode('first '))
      await gate
      controller.enqueue(new TextEncoder().encode('second'))
      controller.close()
    }
  }), { headers: { 'content-type': 'text/event-stream' } }))

  const { headers, body } = await request(url)
  strictEqual(headers['transfer-encoding'], 'chunked')
  strictEqual(headers['content-length'], undefined)

  // The first chunk arrives while the stream is still open
  const [first] = await once(body, 'data')
  strictEqual(first.toString(), 'first ')
  deepStrictEqual(outcomes, [])

  release()
  let rest = ''
  for await (const chunk of body) {
    rest += chunk
  }

  strictEqual(rest, 'second')
  deepStrictEqual(outcomes, ['written'])
})

test('a large body is written no faster than the socket takes it, and arrives whole', async t => {
  // Each chunk is larger than what the response buffers, so each write asks for a drain
  const chunk = new Uint8Array(64 * 1024).fill(97)
  const chunks = 64
  let pulled = 0
  const { url, outcomes, writes } = await serve(t, () => new Response(new ReadableStream({
    pull (controller) {
      if (pulled++ === chunks) {
        controller.close()
      } else {
        controller.enqueue(chunk)
      }
    }
  }, { highWaterMark: 0 })))

  const { body } = await request(url)

  let received = 0
  for await (const data of body) {
    received += data.length
  }

  strictEqual(received, chunks * chunk.length)
  strictEqual(writes.unawaited, 0)
  deepStrictEqual(outcomes, ['written'])
})

test('the body is canceled when the client goes away', async t => {
  let canceled
  const cancellation = new Promise(resolve => { canceled = resolve })
  const { url, outcomes, settled } = await serve(t, () => new Response(new ReadableStream({
    start (controller) {
      controller.enqueue(new TextEncoder().encode('first'))
    },
    cancel (reason) {
      canceled(reason ?? 'canceled')
    }
  })))

  const socket = connect(new URL(url).port, '127.0.0.1')
  await once(socket, 'connect')
  socket.write('GET / HTTP/1.1\r\nhost: localhost\r\n\r\n')
  await once(socket, 'data')
  socket.destroy()

  ok(await cancellation)
  await settled()
  deepStrictEqual(outcomes, ['written'])
})

test('the body is canceled when the client left before the response was made', async t => {
  let canceled
  const cancellation = new Promise(resolve => { canceled = resolve })
  let written
  const locked = new Promise(resolve => { written = resolve })
  const server = createServer((req, res) => {
    // The Worker answers after the client went away
    res.once('close', async () => {
      const body = new ReadableStream({
        start (controller) {
          controller.enqueue(new TextEncoder().encode('first'))
        },
        cancel () {
          canceled(true)
        }
      })

      await writeResponse(res, new Response(body))
      written(body.locked)
    })
  })

  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  t.after(() => {
    server.closeAllConnections()
    server.close()
  })

  const socket = connect(server.address().port, '127.0.0.1')
  await once(socket, 'connect')
  socket.write('GET / HTTP/1.1\r\nhost: localhost\r\n\r\n')
  await once(server, 'request')
  socket.destroy()

  ok(await cancellation)
  strictEqual(await locked, false)
})

test('a body which fails is thrown, for the caller to destroy the response', async t => {
  const failure = new Error('the body failed')
  const { url, outcomes } = await serve(t, () => new Response(new ReadableStream({
    start (controller) {
      controller.enqueue(new TextEncoder().encode('first'))
    },
    pull (controller) {
      controller.error(failure)
    }
  })))

  // The connection is closed, before the headers or after them
  await rejects(async () => {
    const { body } = await request(url)
    await body.text()
  })
  deepStrictEqual(outcomes, [failure])
})
