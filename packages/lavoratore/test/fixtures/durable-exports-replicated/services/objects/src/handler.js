// GET /<binding>/<name>/<method>: calls the method of the object, i.e. /COUNTER/a/increment
export default {
  async fetch (request, env) {
    const url = new URL(request.url)
    const [, binding, name, method] = url.pathname.split('/')

    // Drains this member, as watt-extra does on behalf of ICC
    if (binding === '_drain') {
      try {
        const message = {}

        if (url.searchParams.has('generation')) {
          message.generation = Number(url.searchParams.get('generation'))
        }

        if (url.searchParams.has('wait')) {
          message.wait = url.searchParams.get('wait') !== 'false'
        }

        return Response.json(await globalThis.platformatic.messaging.send('objects', 'plt:lavoratore:drain', message))
      } catch (err) {
        return Response.json({ code: err.code, message: err.message }, { status: 400 })
      }
    }

    // Promotes this member, as watt-extra does on behalf of ICC, with the generation of the approval when given
    if (binding === '_promote') {
      const message = url.searchParams.has('generation') ? { generation: Number(url.searchParams.get('generation')) } : {}

      try {
        return Response.json(await globalThis.platformatic.messaging.send('objects', 'plt:lavoratore:promote', message))
      } catch (err) {
        return Response.json({ code: err.code, message: err.message }, { status: 400 })
      }
    }

    if (!env[binding]) {
      return Response.json({ error: `No binding ${binding}` }, { status: 404 })
    }

    try {
      return Response.json(await env[binding].getByName(name)[method]())
    } catch (err) {
      return Response.json({ code: err.code, message: err.message }, { status: 503 })
    }
  }
}
