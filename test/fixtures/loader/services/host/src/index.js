import { WorkerEntrypoint } from 'cloudflare:workers'

let loads = 0

export class Greeter extends WorkerEntrypoint {
  greet () {
    return `Hello, ${this.ctx.props.name}!`
  }

  fetch () {
    return new Response(`Intercepted for ${this.ctx.props.name}`)
  }
}

const counterCode = {
  compatibilityDate: '2026-10-01',
  mainModule: 'index.js',
  modules: {
    'index.js': `
      let count = 0
      export default {
        fetch () {
          return Response.json({ count: ++count })
        }
      }
    `
  }
}

const rpcCode = {
  compatibilityDate: '2026-10-01',
  mainModule: 'src/index.js',
  modules: {
    'src/index.js': `
      import { RpcTarget, WorkerEntrypoint } from 'cloudflare:workers'
      import { double } from './lib/math.js'
      import message from '../data/message.txt'
      import config from '../data/config.json'
      import legacy from './legacy.cjs'

      class Counter extends RpcTarget {
        #value = 0
        increment () {
          return ++this.#value
        }
      }

      export class Named extends WorkerEntrypoint {
        hi () {
          return 'hi from ' + this.ctx.props.who
        }
      }

      export default class extends WorkerEntrypoint {
        add (a, b) {
          return a + b
        }

        modules () {
          return { double: double(21), message, config, legacy: legacy() }
        }

        counter () {
          return new Counter()
        }

        async bindings () {
          return {
            name: this.env.NAME,
            greeting: await this.env.GREETER.greet(),
            sum: await this.env.CALC.add(1, 2),
            calc: await (await this.env.CALC.fetch('http://ignored/hello')).text()
          }
        }

        async outbound (url) {
          try {
            return await (await fetch(url)).text()
          } catch (error) {
            return 'error: ' + error.message
          }
        }

        fetch (request) {
          return new Response('dynamic ' + request.method + ' ' + new URL(request.url).pathname)
        }
      }
    `,
    'src/lib/math.js': 'export function double (value) { return value * 2 }',
    'src/legacy.cjs': { cjs: 'module.exports = function () { return "commonjs" }' },
    'data/message.txt': { text: 'hello text' },
    'data/config.json': { json: { enabled: true } }
  }
}

function rpcWorker (env, ctx, globalOutbound) {
  return env.LOADER.load({
    ...rpcCode,
    env: { NAME: 'dynamic', GREETER: ctx.exports.Greeter({ props: { name: 'Alice' } }), CALC: env.CALC },
    globalOutbound
  })
}

export default {
  async fetch (request, env, ctx) {
    switch (new URL(request.url).pathname) {
      case '/load':
        return env.LOADER.load(counterCode).getEntrypoint().fetch(request)
      case '/get': {
        const worker = env.LOADER.get('counter-v1', async () => {
          loads++
          return counterCode
        })
        const { count } = await (await worker.getEntrypoint().fetch('http://dynamic/')).json()
        return Response.json({ count, loads })
      }
      case '/fetch':
        return rpcWorker(env, ctx).getEntrypoint().fetch('http://dynamic/path', { method: 'POST' })
      case '/rpc': {
        const worker = rpcWorker(env, ctx)
        const entrypoint = worker.getEntrypoint()

        return Response.json({
          sum: await entrypoint.add(2, 3),
          counter: await entrypoint.counter().increment(),
          named: await worker.getEntrypoint('Named', { props: { who: 'host' } }).hi(),
          modules: await entrypoint.modules()
        })
      }
      case '/bindings':
        return Response.json(await rpcWorker(env, ctx).getEntrypoint().bindings())
      case '/outbound':
        return Response.json({
          inherit: await rpcWorker(env, ctx).getEntrypoint().outbound('http://calc.plt.local/mesh'),
          blocked: await rpcWorker(env, ctx, null).getEntrypoint().outbound('http://calc.plt.local/mesh'),
          custom: await rpcWorker(env, ctx, ctx.exports.Greeter({ props: { name: 'Bob' } }))
            .getEntrypoint()
            .outbound('https://example.com/')
        })
      case '/error':
        try {
          await env.LOADER.get('broken', async () => {
            throw new Error('cannot load code')
          })
            .getEntrypoint()
            .fetch('http://dynamic/')
          return Response.json({ error: null })
        } catch (error) {
          return Response.json({ error: error.message })
        }
      default:
        return new Response('Not Found', { status: 404 })
    }
  }
}
