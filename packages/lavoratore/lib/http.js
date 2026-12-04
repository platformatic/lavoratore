import { Readable } from 'node:stream'
import { takeBufferedBody } from './buffered-body.js'

const bodylessMethods = new Set(['GET', 'HEAD'])

// Converts a Node.js IncomingMessage (or a light-my-request one) to a Fetch API Request. res can also be the socket of an
// upgrade request, which has no body.
export function toRequest (req, res, withBody = true) {
  const protocol = req.socket?.encrypted ? 'https' : 'http'
  const url = new URL(req.url, `${protocol}://${req.headers.host ?? 'localhost'}`)
  const headers = new Headers()

  for (const [name, value] of Object.entries(req.headers)) {
    // Skip HTTP/2 pseudo-headers
    if (name.startsWith(':') || value === undefined) {
      continue
    }

    if (Array.isArray(value)) {
      for (const item of value) {
        headers.append(name, item)
      }
    } else {
      headers.set(name, value)
    }
  }

  // Abort the request if the client goes away before the response is completed
  const controller = new AbortController()
  res.once('close', () => {
    if (!res.writableFinished) {
      controller.abort()
    }
  })

  const init = { method: req.method, headers, signal: controller.signal }

  if (withBody && !bodylessMethods.has(req.method)) {
    init.body = Readable.toWeb(req)
    init.duplex = 'half'
  }

  return new Request(url, init)
}

// Writes a Fetch API Response to a Node.js ServerResponse
export async function writeResponse (res, response) {
  const headers = {}

  for (const [name, value] of response.headers) {
    if (name !== 'set-cookie') {
      headers[name] = value
    }
  }

  const cookies = response.headers.getSetCookie?.() ?? []
  if (cookies.length) {
    headers['set-cookie'] = cookies
  }

  // A body which was given whole, as a string, is written at once with its length: the most common case, i.e. JSON
  // and text, costs one write to the socket and no stream
  // Not with trailers, which need the chunked coding: such a response is written from its stream, as before
  const buffered = headers.trailer === undefined ? takeBufferedBody(response) : undefined

  if (buffered !== undefined) {
    // One framing only: a length, and no transfer coding the Worker asked for
    delete headers['transfer-encoding']
    headers['content-length'] = Buffer.byteLength(buffered)
    res.writeHead(response.status, response.statusText, headers)
    res.end(buffered)
    return
  }

  res.writeHead(response.status, response.statusText, headers)

  if (!response.body) {
    res.end()
    return
  }

  await writeBody(res, response.body)
}

// Writes a stream to the response, chunk by chunk as they come. This is what pipeline() of node:stream does, which
// costs several times more for each response: it waits for the socket when it is full, it stops reading the body when
// the client goes away, and a body which fails is thrown, for the caller to destroy the response.
async function writeBody (res, body) {
  const reader = body.getReader()
  let closed = false

  function onClose () {
    closed = true
    reader.cancel().catch(noop)
  }

  // The client can be gone already, when it left while the Worker was making the response: the body is canceled
  // here too, or what feeds it would go on for nobody
  if (res.destroyed) {
    onClose()
  } else {
    res.once('close', onClose)
  }

  try {
    while (true) {
      // A response which was closed takes no more chunks: its body was canceled
      if (closed) {
        return
      }

      const { done, value } = await reader.read()

      if (done) {
        break
      }

      if (!closed && !res.write(value)) {
        await drained(res)
      }
    }

    if (!closed) {
      res.end()
    }
  } finally {
    res.removeListener('close', onClose)
    reader.releaseLock()
  }
}

function noop () {}

// Resolves when the response takes chunks again, or when it closes: a wait for a drain must not outlive the response
function drained (res) {
  return new Promise(resolve => {
    function done () {
      res.removeListener('drain', done)
      res.removeListener('close', done)
      resolve()
    }

    res.once('drain', done)
    res.once('close', done)
  })
}

// Clones a Fetch API Request (which can come from a different undici instance) into fetch() arguments
export function toFetchInit (request) {
  const init = { method: request.method, headers: Array.from(request.headers), redirect: 'manual' }

  if (request.body) {
    init.body = request.body
    init.duplex = 'half'
  }

  return init
}

export function toApplicationUrl (url, application) {
  const destination = new URL(url)
  destination.protocol = 'http:'
  destination.host = `${application}.plt.local`
  return destination
}
