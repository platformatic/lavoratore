export default {
  async fetch (request, env) {
    const url = new URL(request.url)

    // Forward to the objects application, whose workers are selected in round robin
    if (url.pathname.startsWith('/objects/')) {
      return env.OBJECTS.fetch(new URL(url.pathname.slice('/objects'.length) + url.search, url), request)
    }

    const [, kind, name] = url.pathname.split('/')

    switch (kind) {
      case 'counter':
        return Response.json(await env.COUNTER.getByName(name).increment())
      // The binding uses the name the class had before being renamed
      case 'room':
        return Response.json({ messages: await env.ROOM.getByName(name).list() })
      default:
        return new Response('Not Found', { status: 404 })
    }
  }
}
