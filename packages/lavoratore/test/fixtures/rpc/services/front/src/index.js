export default {
  async fetch (request, env) {
    switch (new URL(request.url).pathname) {
      case '/add':
        return Response.json({ result: await env.CALC.add(2, 3) })
      case '/env':
        return Response.json({ greeting: await env.CALC.greeting() })
      case '/stub': {
        const counter = await env.CALC.counter(10)

        try {
          await counter.increment()
          return Response.json({ value: await counter.increment() })
        } finally {
          counter[Symbol.dispose]()
        }
      }
      case '/pipeline':
        return Response.json({ value: await env.CALC.counter(41).increment() })
      case '/callback':
        return Response.json({ values: await env.CALC.apply([1, 2, 3], value => value * 2) })
      case '/named':
        return Response.json({ name: await env.ADMIN.whoami() })
      case '/error':
        try {
          await env.CALC.fail()
          return Response.json({ error: null })
        } catch (error) {
          return Response.json({ name: error.name, message: error.message })
        }
      case '/missing':
        try {
          await env.PLAIN.anything()
          return Response.json({ error: null })
        } catch (error) {
          return Response.json({ failed: true })
        }
      case '/fetch':
        return env.CALC.fetch('http://ignored/hello')
      default:
        return new Response('Not Found', { status: 404 })
    }
  }
}
