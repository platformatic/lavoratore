// Calls go to the objects application of this member, which forwards them to the member owning each object
export default {
  async fetch (request, env) {
    const url = new URL(request.url)
    const [, kind, name, action] = url.pathname.split('/')

    if (kind === 'socket') {
      return env.COUNTER.getByName(name).fetch(request)
    }

    try {
      switch (`${kind}/${action}`) {
        case 'counter/increment':
          return Response.json(await env.COUNTER.getByName(name).increment())
        case 'counter/closes':
          return Response.json(await env.COUNTER.getByName(name).closes())
        case 'counter/read':
          return Response.json(await env.COUNTER.getByName(name).read())
        case 'counter/stall-before':
          return Response.json(await env.COUNTER.getByName(name).stall(6000, false))
        case 'counter/stall-after':
          return Response.json(await env.COUNTER.getByName(name).stall(6000, true))
        case 'alarm/schedule':
          return Response.json(await env.ALARM.getByName(name).schedule(Number(url.searchParams.get('delay') ?? 200)))
        case 'alarm/status':
          return Response.json(await env.ALARM.getByName(name).status())
        default:
          return new Response('Not Found', { status: 404 })
      }
    } catch (err) {
      return Response.json({ code: err.code, message: err.message }, { status: 503 })
    }
  }
}
