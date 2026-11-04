// Calls go to the threads of this member, which forward them to the member owning each shard of the namespace
export default {
  async fetch (request, env) {
    const { pathname, searchParams } = new URL(request.url)
    const key = searchParams.get('key')

    try {
      switch (pathname) {
        case '/put':
          await env.KV.put(key, await request.text(), { metadata: { member: process.env.PLT_TESTS_MEMBER_ID } })
          return Response.json({ ok: true })
        case '/get':
          return Response.json(await env.KV.getWithMetadata(key))
        case '/delete':
          await env.KV.delete(key)
          return Response.json({ ok: true })
        case '/list':
          return Response.json(await env.KV.list({ prefix: searchParams.get('prefix'), cursor: searchParams.get('cursor'), limit: Number(searchParams.get('limit') ?? 1000) }))
        default:
          return new Response('Not Found', { status: 404 })
      }
    } catch (err) {
      return Response.json({ code: err.code, message: err.message }, { status: 503 })
    }
  }
}
