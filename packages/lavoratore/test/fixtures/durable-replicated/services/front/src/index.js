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

    // Asks a member to move objects of the Counter class to another, as the rebalancer does
    if (kind === 'move-objects') {
      try {
        const result = await globalThis.platformatic.messaging.send('objects', 'plt:lavoratore:durable-objects:move-objects', {
          from: url.searchParams.get('from'),
          keyId: url.searchParams.get('keyId'),
          count: Number(url.searchParams.get('count') ?? 1),
          to: url.searchParams.get('to'),
          owner: url.searchParams.get('owner'),
          // A move which balances the members says so: without the flag it moves the objects as an evacuation does
          ...(url.searchParams.has('evacuation') ? { evacuation: url.searchParams.get('evacuation') === 'true' } : {}),
          // The most objects in memory the move may take
          ...(url.searchParams.has('active') ? { active: Number(url.searchParams.get('active')) } : {})
        })

        return Response.json(result)
      } catch (err) {
        return Response.json({ code: err.code, message: err.message }, { status: 400 })
      }
    }

    // Promotes this member, as ICC does through watt-extra
    if (kind === 'promote') {
      const message = url.searchParams.has('generation') ? { generation: Number(url.searchParams.get('generation')) } : {}

      try {
        return Response.json(await globalThis.platformatic.messaging.send('objects', 'plt:lavoratore:promote', message))
      } catch (err) {
        return Response.json({ code: err.code, message: err.message }, { status: 400 })
      }
    }

    // The budget of the restores of this Watt instance, asked as a member which moves an object here does: for the
    // tests which fill it
    if (kind === 'restores') {
      const messaging = globalThis.platformatic.messaging

      try {
        if (action === 'cancel') {
          return Response.json(await messaging.send('lavoratore-replication', 'cancelReservation', { id: name }))
        }

        const bytes = url.searchParams.has('bytes') ? Number(url.searchParams.get('bytes')) : null
        return Response.json(await messaging.send('lavoratore-replication', 'reserve', { prefix: `test/${name}`, bytes, wait: false, waiter: null }))
      } catch (err) {
        return Response.json({ code: err.code, message: err.message }, { status: 400 })
      }
    }

    // Drains this member, as the tools of the Watt instance do
    if (kind === 'drain') {
      try {
        const message = url.searchParams.has('wait') ? { wait: url.searchParams.get('wait') !== 'false' } : {}

        if (url.searchParams.get('force') === 'true') {
          message.force = true
        }

        return Response.json(await globalThis.platformatic.messaging.send('objects', 'plt:lavoratore:drain', message))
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
        case 'counter/burn':
          return Response.json(await env.COUNTER.getByName(name).burn(Number(url.searchParams.get('ms') ?? 100)))
        case 'counter/gated':
          return Response.json(await env.COUNTER.getByName(name).gated())
        case 'counter/open':
          return Response.json(await env.COUNTER.getByName(name).open())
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
