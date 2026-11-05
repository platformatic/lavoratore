// Routes /rooms/<room>?name=<user> to the chat room, and /rooms/<room>/<method> to its RPC methods
export default {
  async fetch (request, env) {
    const url = new URL(request.url)
    const [, kind, room, method] = url.pathname.split('/')

    if (kind !== 'rooms') {
      return new Response('Not Found', { status: 404 })
    }

    const stub = env.ROOMS.getByName(room)

    if (request.headers.get('upgrade') === 'websocket') {
      return stub.fetch(request)
    }

    return Response.json(await stub[method]())
  }
}
