// Calls go to the objects application of this member, which forwards them to the member owning each object
export default {
  async fetch (request, env) {
    const url = new URL(request.url)
    const [, kind, name, action] = url.pathname.split('/')

    if (kind === 'socket') {
      return env.COUNTER.getByName(name).fetch(request)
    }

    // Moves a counter to another member, as the tools of the Watt instance do
    if (kind === 'move') {
      try {
        const className = url.searchParams.get('class') ?? 'Counter'
        const result = await globalThis.platformatic.messaging.send('objects', 'plt:lavoratore:durable-objects:move', {
          className,
          id: (className === 'Alarmed' ? env.ALARM : env.COUNTER).idFromName(name).toString(),
          to: url.searchParams.get('to'),
          prepare: url.searchParams.get('prepare') !== 'false'
        })

        return Response.json(result)
      } catch (err) {
        return Response.json({ code: err.code, message: err.message }, { status: 400 })
      }
    }

    // Drains this member, as the tools of the Watt instance do
    if (kind === 'drain') {
      try {
        return Response.json(await globalThis.platformatic.messaging.send('objects', 'plt:lavoratore:drain', {}))
      } catch (err) {
        return Response.json({ code: err.code, message: err.message }, { status: 400 })
      }
    }

    try {
      switch (`${kind}/${action}`) {
        case 'counter/increment':
          return Response.json(await env.COUNTER.getByName(name).increment())
        case 'counter/read':
          return Response.json(await env.COUNTER.getByName(name).read())
        case 'counter/slow':
          return Response.json(await env.COUNTER.getByName(name).slow(Number(url.searchParams.get('ms') ?? 3000)))
        case 'counter/closes':
          return Response.json(await env.COUNTER.getByName(name).closes())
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
