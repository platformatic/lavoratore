import { exportKV, importKV } from '@platformatic/lavoratore/kv'

// Values which JSON cannot represent are tagged
async function encode (value) {
  if (value instanceof Map) {
    const entries = []

    for (const [key, entry] of value) {
      entries.push([key, await encode(entry)])
    }

    return { $map: entries }
  }

  if (value instanceof ArrayBuffer) {
    return { $arrayBuffer: Buffer.from(value).toString('base64') }
  }

  if (value instanceof ReadableStream) {
    return { $stream: await new Response(value).text() }
  }

  if (Array.isArray(value)) {
    return Promise.all(value.map(encode))
  }

  if (value && typeof value === 'object') {
    const result = {}

    for (const [key, entry] of Object.entries(value)) {
      result[key] = await encode(entry)
    }

    return result
  }

  return value ?? null
}

function decode (value) {
  if (value && typeof value === 'object') {
    if (value.$bytes) {
      return new Uint8Array(Buffer.from(value.$bytes, 'base64'))
    }

    if (value.$fill) {
      return new Uint8Array(value.$fill[1]).fill(value.$fill[0])
    }

    if (value.$stream !== undefined) {
      return new Blob([value.$stream]).stream()
    }

    if (Array.isArray(value)) {
      return value.map(decode)
    }

    return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, decode(entry)]))
  }

  return value
}

export default {
  // POST /call { binding, method, args } calls a method of a KV binding and returns its result
  async fetch (request, env) {
    const { pathname, searchParams } = new URL(request.url)

    try {
      if (pathname === '/call') {
        const { binding, method, args } = await request.json()
        return Response.json({ result: await encode(await env[binding][method](...decode(args))) })
      }

      if (pathname === '/import') {
        return Response.json({ result: await importKV(env[searchParams.get('binding')], await request.text()) })
      }

      if (pathname === '/export') {
        return Response.json({ result: await exportKV(env[searchParams.get('binding')]) })
      }

      if (pathname === '/other') {
        return env.OTHER.fetch(new Request(`http://other/?${searchParams}`, { method: request.method }))
      }

      return new Response('Not found', { status: 404 })
    } catch (error) {
      return Response.json({ error: { name: error.name, message: error.message } }, { status: 500 })
    }
  }
}
