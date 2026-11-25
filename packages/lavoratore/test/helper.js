import { create, transform } from '@platformatic/runtime'
import { existsSync } from 'node:fs'
import { mkdir, symlink } from 'node:fs/promises'
import { resolve } from 'node:path'

const packageRoot = resolve(import.meta.dirname, '..')
export const fixturesDir = resolve(import.meta.dirname, 'fixtures')

// Fixtures load the capability by name, so it must be resolvable from node_modules
export async function linkPackage () {
  const destination = resolve(packageRoot, 'node_modules/@platformatic/lavoratore')

  if (existsSync(destination)) {
    return
  }

  await mkdir(resolve(destination, '..'), { recursive: true })
  await symlink(packageRoot, destination, 'dir')
}

// configure(config) changes the configuration of the runtime before it is created
export async function createRuntime (t, fixture, configure) {
  await linkPackage()

  const root = resolve(fixturesDir, fixture)
  const runtime = await create(root, 'platformatic.runtime.json', {
    setupSignals: false,
    async transform (config, ...args) {
      config = await transform(config, ...args)
      config.server = { ...config.server, hostname: '127.0.0.1', port: 0 }
      config.logger = { ...config.logger, level: process.env.PLT_TESTS_DEBUG === 'true' ? 'trace' : 'fatal' }
      configure?.(config)
      return config
    }
  })

  t.after(() => runtime.close())

  const url = await runtime.start()
  return { runtime, root, url }
}

// Connects with the WebSocket client of Node.js, and collects messages and the close event
export async function connectWebSocket (t, url, protocols) {
  const ws = new WebSocket(url.replace(/^http/, 'ws'), protocols)
  ws.binaryType = 'arraybuffer'

  const messages = []
  const waiters = []

  ws.addEventListener('message', ({ data }) => {
    const waiter = waiters.shift()

    if (waiter) {
      waiter(data)
    } else {
      messages.push(data)
    }
  })

  const closed = new Promise(resolve => ws.addEventListener('close', ({ code, reason, wasClean }) => resolve({ code, reason, wasClean })))
  t.after(() => ws.close())

  await new Promise((resolve, reject) => {
    ws.addEventListener('open', resolve, { once: true })
    ws.addEventListener('error', () => reject(new Error(`Cannot connect to ${url}`)), { once: true })
  })

  return {
    ws,
    closed,
    next () {
      if (messages.length > 0) {
        return Promise.resolve(messages.shift())
      }

      return new Promise(resolve => waiters.push(resolve))
    },
    async json (data) {
      ws.send(data)
      return JSON.parse(await this.next())
    }
  }
}

// Joins a room of the chat fixture, the chat room of cloudflare/workers-chat-demo, and returns the messages received
// before it is ready
export async function joinChat (t, url, room, name) {
  const client = await connectWebSocket(t, `${url}/api/room/${room}/websocket`)
  client.ws.send(JSON.stringify({ name }))

  const backlog = []

  while (true) {
    const message = JSON.parse(await client.next())

    if (message.ready) {
      break
    }

    backlog.push(message)
  }

  client.backlog = backlog
  client.receive = async () => JSON.parse(await client.next())
  client.say = message => client.ws.send(JSON.stringify({ message }))
  return client
}
