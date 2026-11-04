export default {
  async fetch (request, env) {
    const { searchParams } = new URL(request.url)
    const key = searchParams.get('key')

    if (request.method === 'POST') {
      await env.SHARED.put(key, searchParams.get('value'))
      return Response.json({ ok: true })
    }

    return Response.json({ value: await env.SHARED.get(key) })
  }
}
