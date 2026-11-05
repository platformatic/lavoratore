// Runs an operation and returns the error it throws, if any
async function capture (fn) {
  try {
    await fn()
    return null
  } catch (err) {
    return { name: err.name, message: err.message }
  }
}

export default {
  async fetch (request, env) {
    const url = new URL(request.url)

    if (url.pathname.startsWith('/consumer/')) {
      return env.CONSUMER.fetch(new URL(url.pathname.slice('/consumer'.length) + url.search, url), request)
    }

    const [, kind, binding] = url.pathname.split('/')

    switch (kind) {
      case 'send': {
        const { body, options } = await request.json()
        await env[binding].send(body, options)
        return Response.json({ ok: true })
      }
      case 'batch': {
        const { messages, options } = await request.json()
        await env[binding].sendBatch(messages, options)
        return Response.json({ ok: true })
      }
      // Bodies which only some content types support
      case 'types':
        await env.JOBS.sendBatch([
          { body: 'hello', contentType: 'text' },
          { body: new Uint8Array([1, 2, 3]), contentType: 'bytes' },
          { body: { a: 1 }, contentType: 'json' },
          { body: { date: new Date(0), map: new Map([['k', 1]]) } }
        ])
        return Response.json({ ok: true })
      case 'limits':
        return Response.json({
          tooLarge: await capture(() => env.JOBS.send('x'.repeat(128 * 1024 + 1), { contentType: 'text' })),
          batchTooLarge: await capture(() => env.JOBS.sendBatch(Array.from({ length: 3 }, () => ({ body: 'x'.repeat(100 * 1024), contentType: 'text' })))),
          tooMany: await capture(() => env.JOBS.sendBatch(Array.from({ length: 101 }, (_, i) => ({ body: i })))),
          delayTooLong: await capture(() => env.JOBS.send(1, { delaySeconds: 43201 })),
          wrongContentType: await capture(() => env.JOBS.send(1, { contentType: 'xml' })),
          notText: await capture(() => env.JOBS.send(1, { contentType: 'text' })),
          notCloneable: await capture(() => env.JOBS.send(() => {}))
        })
      default:
        return new Response('Not Found', { status: 404 })
    }
  }
}
