// Calls go to the Lavoratore applications of this member, which forward them to the member owning each object
export default {
  async fetch (request, env) {
    const url = new URL(request.url)
    const [, kind, name, action] = url.pathname.split('/')
    const alarms = { alarm: env.ALARM, 'other-alarm': env.OTHER_ALARM }

    try {
      if (kind === 'counter' && action === 'increment') {
        return Response.json(await env.COUNTER.getByName(name).increment())
      }

      if (alarms[kind] && action === 'schedule') {
        return Response.json(await alarms[kind].getByName(name).schedule())
      }

      if (alarms[kind] && action === 'status') {
        return Response.json(await alarms[kind].getByName(name).status())
      }

      return new Response('Not Found', { status: 404 })
    } catch (err) {
      return Response.json({ code: err.code, message: err.message }, { status: 503 })
    }
  }
}
