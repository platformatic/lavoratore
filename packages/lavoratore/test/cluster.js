// The parseArgs wattpm gives the commands in their context, not the one of node:util: its signature is another one
import { parseArgs } from '@platformatic/foundation'
import { loadApplicationsCommands } from '@platformatic/runtime'
import { fork } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { connect, createServer } from 'node:net'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'
import { ok, strictEqual } from 'node:assert'
import { request } from 'undici'
import { fixturesDir, linkPackage } from './helper.js'

export const valkeyUrl = process.env.PLT_TESTS_VALKEY_URL

// The next port to try, in a block of this process: test files run in a process each
let nextPort = 20000 + (process.pid % 90) * 100

// A free port for the listener of a member, below the ports the kernel hands out when a server listens on port 0, as
// the HTTP server of each runtime does. A port found by listening on 0 and closing can be handed out again to that
// server before the member listens on it: both allow the port to be reused, so both would listen on it, and the kernel
// would deliver HTTP requests to the listener of the member, which answers 426.
export async function getFreePort () {
  for (let attempts = 0; attempts < 1000; attempts++) {
    const port = nextPort++

    if (nextPort >= 30000) {
      nextPort = 20000
    }

    const server = createServer()

    try {
      server.listen(port, '127.0.0.1')
      await once(server, 'listening')
    } catch {
      continue
    } finally {
      server.close()
    }

    return port
  }

  throw new Error('No free port found')
}

// With keepAlive false the connection is closed with the response, for the calls in flight while a member stops: left
// open, it would hold the server of the member until the client drops it, seconds later
export async function call (member, path, { keepAlive = true } = {}) {
  const { statusCode, body } = await request(member.url + path, { signal: AbortSignal.timeout(30000), reset: !keepAlive })
  const text = await body.text()

  // A response which is not JSON, i.e. an empty one from a member which is stopping, is reported with its status
  try {
    return { statusCode, payload: JSON.parse(text) }
  } catch {
    return { statusCode, payload: { raw: text } }
  }
}

export async function getJSON (member, path) {
  const { statusCode, payload } = await call(member, path)
  strictEqual(statusCode, 200, JSON.stringify(payload))
  return payload
}

export async function waitFor (fn, timeout = 20000) {
  const deadline = Date.now() + timeout

  while (true) {
    const result = await fn()

    if (result || Date.now() > deadline) {
      return result
    }

    await sleep(100)
  }
}

export async function createCluster (t, fixture = 'durable-cluster') {
  await linkPackage()

  const keyPrefix = `lavoratore-test-${randomUUID()}`
  const members = new Set()
  // Including the members which were closed or killed, whose logs are written too
  const started = new Set()
  const folders = []

  t.after(async () => {
    if (process.env.PLT_TESTS_LOGS) {
      for (const member of started) {
        await writeFile(join(process.env.PLT_TESTS_LOGS, `${member.memberId}.log`), member.logs.map(({ line }) => line).join('\n'))
      }
    }

    await Promise.all(Array.from(members, member => member.close()))
    await Promise.all(folders.map(folder => rm(folder, { recursive: true, force: true, maxRetries: 10 })))
  })

  // Restarting a member with the same options keeps its identity, address and storage
  async function start ({ memberId = randomUUID(), port, storage, redis = valkeyUrl, workers = 2, idleTimeout = 60000, dormantTimeout = 0, maxDormantObjects = 10000, drainTimeout = 10000, rebalance = false, rebalanceInterval = 2000, activeObjects = 'idle', policy = 'even', maxRestoreBytes = 0, ttl = 10, promoted = true, deployment = null, context = null } = {}) {
    port ??= await getFreePort()

    if (!storage) {
      storage = await mkdtemp(join(tmpdir(), 'lavoratore-cluster-'))
      folders.push(storage)
    }

    // The fixture can be an absolute path, for the tests of the other packages
    const child = fork(resolve(fixturesDir, fixture, 'start.js'), {
      env: {
        ...process.env,
        // The deployment identity of the member, as ICC bakes it into the image, when given
        ...(deployment ? { PLT_DEPLOYMENT_ID: deployment } : {}),
        PLT_TESTS_VALKEY_URL: redis,
        PLT_TESTS_KEY_PREFIX: keyPrefix,
        PLT_TESTS_MEMBER_ID: memberId,
        PLT_TESTS_DO_PORT: String(port),
        PLT_TESTS_DO_STORAGE: storage,
        PLT_TESTS_WORKERS: String(workers),
        PLT_TESTS_IDLE_TIMEOUT: String(idleTimeout),
        // The tests which evict an object look at the release of its lease: nothing is dormant unless they ask
        PLT_TESTS_DORMANT_TIMEOUT: String(dormantTimeout),
        PLT_TESTS_MAX_DORMANT_OBJECTS: String(maxDormantObjects),
        PLT_TESTS_DRAIN_TIMEOUT: String(drainTimeout),
        PLT_TESTS_REBALANCE: String(rebalance),
        PLT_TESTS_REBALANCE_INTERVAL: String(rebalanceInterval),
        PLT_TESTS_REBALANCE_ACTIVE_OBJECTS: activeObjects,
        PLT_TESTS_REBALANCE_POLICY: policy,
        PLT_TESTS_MAX_RESTORE_BYTES: String(maxRestoreBytes),
        PLT_TESTS_TTL: String(ttl),
        PLT_TESTS_PROMOTED: String(promoted),
        // What whoever runs the deployment tells about it, see the start script of the fixture
        ...(context === null ? {} : { PLT_TESTS_DEPLOYMENT_CONTEXT: JSON.stringify(context) })
      },
      stdio: ['ignore', 'pipe', 'pipe', 'ipc']
    })

    const member = { memberId, port, storage, redis, child, logs: [], url: null }
    const record = data => {
      for (const line of data.toString().split('\n')) {
        if (line.trim()) {
          member.logs.push({ time: Date.now(), line })
        }
      }
    }

    child.stdout.on('data', record)
    child.stderr.on('data', record)

    const exited = once(child, 'exit')

    member.kill = async () => {
      child.kill('SIGKILL')
      await exited
      members.delete(member)
    }

    // Changes the number of workers of the objects application of the running member
    member.setWorkers = async workers => {
      child.send({ workers })

      while (true) {
        const [message] = await once(child, 'message')

        if (message?.workers === workers) {
          return
        }
      }
    }

    member.close = async () => {
      if (child.exitCode === null && child.signalCode === null) {
        child.send('close')
        await Promise.race([exited, sleep(10000, null, { ref: false })])
        child.kill('SIGKILL')
      }

      members.delete(member)
    }

    members.add(member)
    started.add(member)

    const [message] = await Promise.race([
      once(child, 'message'),
      exited.then(() => {
        throw new Error(`The member exited during startup:\n${member.logs.map(({ line }) => line).join('\n')}`)
      })
    ])

    member.url = message.url
    return member
  }

  return { start, keyPrefix }
}

// Sends a command to an application of a member through the ITC of its runtime, as watt-extra sends the ones of ICC
export async function sendCommand (member, application, name, payload) {
  const id = randomUUID()

  const answer = new Promise((resolve, reject) => {
    function onMessage (message) {
      if (message?.command !== id) {
        return
      }

      member.child.off('message', onMessage)

      if (message.error) {
        reject(new Error(message.error))
      } else {
        resolve(message.result)
      }
    }

    member.child.on('message', onMessage)
  })

  member.child.send({ command: { id, application, name, payload } })
  return answer
}

// Runs a command as wattpm does, from the folder of the runtime, with the configuration of a member
export async function runCommand (t, member, cluster, name, args, { fixture = 'durable-replicated', env = {} } = {}) {
  await linkPackage()

  // A deployment identity given for the command does not outlive it
  const previousDeployment = process.env.PLT_DEPLOYMENT_ID

  Object.assign(process.env, {
    PLT_TESTS_KEY_PREFIX: cluster.keyPrefix,
    PLT_TESTS_MEMBER_ID: member.memberId,
    PLT_TESTS_DO_PORT: String(member.port),
    PLT_TESTS_DO_STORAGE: member.storage,
    PLT_TESTS_IDLE_TIMEOUT: '60000',
    PLT_TESTS_DORMANT_TIMEOUT: '0',
    PLT_TESTS_MAX_DORMANT_OBJECTS: '10000',
    PLT_TESTS_DRAIN_TIMEOUT: '10000',
    PLT_TESTS_REBALANCE: 'false',
    PLT_TESTS_REBALANCE_INTERVAL: '2000',
    PLT_TESTS_REBALANCE_ACTIVE_OBJECTS: 'idle',
    PLT_TESTS_REBALANCE_POLICY: 'even',
    PLT_TESTS_MAX_RESTORE_BYTES: '0',
    PLT_TESTS_TTL: '10',
    PLT_TESTS_PROMOTED: 'true',
    PLT_TESTS_WORKERS: '2',
    ...env
  })

  // The commands read the configuration of the runtime from the current folder
  const cwd = process.cwd()
  process.chdir(join(fixturesDir, fixture))

  try {
    const { commands, applications } = await loadApplicationsCommands()
    ok(commands[name], `The ${name} command was not found`)

    const messages = []
    const warnings = []
    const failures = []
    const logger = { info: message => messages.push(message), debug () {}, warn: message => warnings.push(message), error: message => warnings.push(message) }

    await commands[name](logger, applications[name].config, args, {
      application: applications[name],
      parseArgs,
      logFatalError: (_, message) => failures.push(message)
    })

    return { messages, warnings, failures }
  } finally {
    process.chdir(cwd)

    if ('PLT_DEPLOYMENT_ID' in env) {
      if (previousDeployment === undefined) {
        delete process.env.PLT_DEPLOYMENT_ID
      } else {
        process.env.PLT_DEPLOYMENT_ID = previousDeployment
      }
    }
  }
}

// A TCP proxy between a member and Valkey, which can simulate a network partition
export async function createProxy (t) {
  const target = new URL(valkeyUrl)
  const sockets = new Set()
  let blocked = false

  const server = createServer(client => {
    if (blocked) {
      client.destroy()
      return
    }

    const upstream = connect(Number(target.port || 6379), target.hostname)

    for (const socket of [client, upstream]) {
      sockets.add(socket)
      socket.on('close', () => sockets.delete(socket))
      socket.on('error', () => {})
    }

    client.pipe(upstream).pipe(client)
    client.on('close', () => upstream.destroy())
    upstream.on('close', () => client.destroy())
  })

  server.listen(0, '127.0.0.1')
  await once(server, 'listening')

  t.after(() => {
    for (const socket of sockets) {
      socket.destroy()
    }

    server.close()
  })

  return {
    // With the credentials of the Valkey server, if any
    url: `redis://${target.username || target.password ? `${target.username}:${target.password}@` : ''}127.0.0.1:${server.address().port}`,
    cut () {
      blocked = true

      for (const socket of sockets) {
        socket.destroy()
      }
    },
    heal () {
      blocked = false
    }
  }
}
