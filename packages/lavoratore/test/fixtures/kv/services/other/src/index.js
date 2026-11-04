export default {
  async fetch (request, env) {
    const key = new URL(request.url).searchParams.get('key')
    return Response.json({ value: await env.SHARED.get(key) })
  }
}
