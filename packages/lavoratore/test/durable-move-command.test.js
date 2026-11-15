import { backends } from '@platformatic/lavoratore-replication/test/backends.js'
import { loadApplicationsCommands } from '@platformatic/runtime'
import { deepStrictEqual, match, ok, strictEqual } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { join } from 'node:path'
import { test } from 'node:test'
import { parseArgs } from 'node:util'
import { Redis } from 'iovalkey'
import { catalogKeyId } from '../lib/durable/catalog.js'
import { createApplicationKey, defaultSecret, idFromName, namespaceKeyId, objectKey as objectKeyOf } from '../lib/durable/ids.js'
import { Mover } from '../lib/durable/move.js'
import { ValkeyRegistry } from '../lib/durable/valkey.js'
import { call, createCluster, getJSON, valkeyUrl, waitFor } from './cluster.js'
import { fixturesDir, linkPackage } from './helper.js'

// Replicas outlive the tests, and their prefix is derived from the name of the object
const run = randomUUID().slice(0, 8)
const linuxOnly = process.platform !== 'linux' ? 'Linux only' : false
const backend = backends.find(backend => !backend.skip) ?? null
const skip = !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : backend === null ? 'No replica backend is configured' : linuxOnly

const command = 'objects:durable-objects:move'
const statusCommand = 'objects:durable-objects:status'
const counterKeyId = namespaceKeyId('objects', 'Counter')

// Runs a command as wattpm does, from the folder of the runtime, with the configuration of a member
async function runCommand (t, member, cluster, name, args, fixture = 'durable-replicated') {
  await linkPackage()

  Object.assign(process.env, {
    PLT_TESTS_KEY_PREFIX: cluster.keyPrefix,
    PLT_TESTS_MEMBER_ID: member.memberId,
    PLT_TESTS_DO_PORT: String(member.port),
    PLT_TESTS_DO_STORAGE: member.storage,
    PLT_TESTS_IDLE_TIMEOUT: '60000',
    PLT_TESTS_DRAIN_TIMEOUT: '10000',
    PLT_TESTS_REBALANCE: 'false',
    PLT_TESTS_REBALANCE_INTERVAL: '2000',
    PLT_TESTS_PROMOTED: 'true',
    PLT_TESTS_WORKERS: '2'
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
  }
}

// Activates counters until one is placed on the owner, and returns it
async function findOwned (via, owner, prefix) {
  for (let i = 0; i < 40; i++) {
    const name = `${prefix}-${run}-${i}`
    const result = await getJSON(via, `/counter/${name}/increment`)

    if (result.member === owner.memberId) {
      return { name, ...result }
    }
  }

  throw new Error(`No object was placed on the member ${owner.memberId}`)
}

function location ({ value, member }) {
  return { value, member }
}

test('wattpm moves a Durable Object by class and name or ID, and reports refusals', { skip }, async t => {
  process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `move-command-${run}`)
  const cluster = await createCluster(t, 'durable-replicated')
  const [a, b] = await Promise.all([cluster.start(), cluster.start()])
  const object = await findOwned(a, a, 'command')
  const objectKey = `objects/${counterKeyId}/${object.id}`

  // By name. The move is marked for the cooldown of the rebalancer, as any move.
  let result = await runCommand(t, a, cluster, command, ['--class', 'Counter', '--name', object.name, '--to', b.memberId])
  deepStrictEqual(result.failures, [])
  deepStrictEqual(result.messages, [`Moved the Durable Object "Counter" named "${object.name}" (${objectKey}) from "${a.memberId}" to "${b.memberId}": stopped on its previous member and activated on "${b.memberId}".`])
  const redis = new Redis(valkeyUrl)
  t.after(() => redis.quit())
  strictEqual(await redis.exists(`${cluster.keyPrefix}:objects:do:moved:${objectKey}`), 1)
  const read = await getJSON(a, `/counter/${object.name}/read`)
  deepStrictEqual(location(read), { value: 1, member: b.memberId })

  // Already there
  result = await runCommand(t, a, cluster, command, ['--class', 'Counter', '--name', object.name, '--to', b.memberId])
  deepStrictEqual(result.failures, [])
  deepStrictEqual(result.messages, [`The Durable Object "Counter" named "${object.name}" (${objectKey}) is on the member "${b.memberId}" already.`])

  // By ID, without the activation on the new member
  result = await runCommand(t, a, cluster, command, ['--class', 'Counter', '--id', object.id, '--to', a.memberId, '--no-prepare'])
  deepStrictEqual(result.failures, [])
  deepStrictEqual(result.messages, [`Moved the Durable Object "Counter" with ID ${object.id} (${objectKey}) from "${b.memberId}" to "${a.memberId}": stopped on its previous member and not activated on "${a.memberId}" yet: its next event activates it.`])
  deepStrictEqual(location(await getJSON(b, `/counter/${object.name}/increment`)), { value: 2, member: a.memberId })

  // The command derives the ID from the name as the application does
  strictEqual(idFromName(createApplicationKey(defaultSecret('objects'), 'objects'), object.name), object.id)

  // Refusals
  result = await runCommand(t, a, cluster, command, ['--class', 'Counter', '--name', object.name, '--to', 'missing'])
  deepStrictEqual(result.failures, [`The Durable Object "Counter" named "${object.name}" (${objectKey}) was not moved to "missing": the member "missing" is not live.`])

  await redis.hset(`${cluster.keyPrefix}:objects:member:${b.memberId}`, 'draining', '1')
  result = await runCommand(t, a, cluster, command, ['--class', 'Counter', '--name', object.name, '--to', b.memberId])
  deepStrictEqual(result.failures, [`The Durable Object "Counter" named "${object.name}" (${objectKey}) was not moved to "${b.memberId}": the member "${b.memberId}" is draining.`])
  await redis.hdel(`${cluster.keyPrefix}:objects:member:${b.memberId}`, 'draining')

  result = await runCommand(t, a, cluster, command, ['--class', 'Counter', '--name', `never-${run}`, '--to', b.memberId])
  match(result.failures[0], /was not moved to .*: it was never activated, or the member it is on is not live\.$/)

  // Invalid arguments
  result = await runCommand(t, a, cluster, command, ['--class', 'Missing', '--name', object.name, '--to', b.memberId])
  deepStrictEqual(result.failures, ['The application "objects" has no Durable Object class named "Missing".'])
  result = await runCommand(t, a, cluster, command, ['--class', 'Counter', '--id', 'nope', '--to', b.memberId])
  deepStrictEqual(result.failures, ['The ID "nope" is not a valid Durable Object ID of the application "objects".'])

  for (const args of [[], ['--class', 'Counter', '--to', b.memberId], ['--class', 'Counter', '--name', 'x'], ['--from', a.memberId, '--class', 'Counter'], ['--name', 'x', '--id', 'y', '--class', 'Counter', '--to', b.memberId]]) {
    result = await runCommand(t, a, cluster, command, args)
    match(result.failures[0], /^Usage: /, JSON.stringify(args))
  }

  result = await runCommand(t, a, cluster, command, ['--from', a.memberId, '--limit', 'many'])
  deepStrictEqual(result.failures, ['The limit must be a positive integer.'])
  result = await runCommand(t, a, cluster, command, ['--bogus'])
  match(result.failures[0], /Unknown option/)
})

test('wattpm moves the Durable Objects placed on a member, up to a limit, and lists the members in the status', { skip }, async t => {
  process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `move-command-from-${run}`)
  const cluster = await createCluster(t, 'durable-replicated')
  const [a, b, c] = await Promise.all([cluster.start(), cluster.start(), cluster.start()])
  const own = await Promise.all(Array.from({ length: 3 }, (_, i) => findOwned(a, a, `from-${i}`)))

  // The objects placed on the other members stay there
  const others = []

  for (let i = 0; i < 10; i++) {
    const name = `other-${run}-${i}`
    const { member } = await getJSON(a, `/counter/${name}/increment`)

    if (member !== a.memberId) {
      others.push({ name, member })
    }
  }

  ok(others.length > 0)

  // The status counts the objects placed on each member
  const count = async member => (await runCommand(t, a, cluster, statusCommand, [])).messages.find(message => message.startsWith(`  ${member.memberId}: `))
  const counted = async member => Number((await count(member)).match(new RegExp(`^  ${member.memberId}: ws://127\\.0\\.0\\.1:${member.port}, load \\d+, (\\d+) Durable Objects$`))[1])
  const placed = await counted(a)
  const placedOnB = await counted(b)
  ok(placed >= 3, `${placed} objects are placed on a`)

  // All the objects of a but one move to b
  const limit = placed - 1
  let result = await runCommand(t, a, cluster, command, ['--from', a.memberId, '--to', b.memberId, '--limit', String(limit)])
  deepStrictEqual(result.failures, [])
  strictEqual(result.messages.length, limit + 1, JSON.stringify(result.messages))
  strictEqual(result.messages.at(-1), `Moved ${limit} of the ${limit} Durable Objects of the application "objects" placed on the member "${a.memberId}" (up to ${limit}): 0 not moved.`)

  let placements = await Promise.all(own.map(object => getJSON(c, `/counter/${object.name}/read`)))
  ok(placements.every(({ member }) => member === a.memberId || member === b.memberId), JSON.stringify(placements))
  ok(placements.filter(({ member }) => member === a.memberId).length <= 1, JSON.stringify(placements))
  ok(placements.every(({ value }) => value === 1))

  // Without a limit, the member is drained: the remaining object goes to a member chosen by the strategy, which is
  // never a draining one, and a is marked as draining
  const redis = new Redis(valkeyUrl)
  t.after(() => redis.quit())
  await redis.hset(`${cluster.keyPrefix}:objects:member:${c.memberId}`, 'draining', '1')

  result = await runCommand(t, a, cluster, command, ['--from', a.memberId])
  deepStrictEqual(result.failures, [])
  deepStrictEqual(result.messages, [`Drained the member "${a.memberId}" of the application "objects": 1 Durable Objects moved, 0 rebound, and it receives no new ones.`])
  strictEqual(await redis.hget(`${cluster.keyPrefix}:objects:member:${a.memberId}`, 'draining'), '1')
  await redis.hdel(`${cluster.keyPrefix}:objects:member:${c.memberId}`, 'draining')

  placements = await Promise.all(own.map(object => getJSON(c, `/counter/${object.name}/read`)))
  deepStrictEqual(placements.map(({ member }) => member), [b.memberId, b.memberId, b.memberId])

  // Nothing is left on a
  result = await runCommand(t, a, cluster, command, ['--from', a.memberId])
  deepStrictEqual(result.messages, [`Drained the member "${a.memberId}" of the application "objects": 0 Durable Objects moved, 0 rebound, and it receives no new ones.`])

  for (const { name, member } of others) {
    strictEqual((await getJSON(a, `/counter/${name}/read`)).member, member)
  }

  match(await count(a), new RegExp(`^  ${a.memberId}: ws://127\\.0\\.0\\.1:${a.port}, load \\d+, 0 Durable Objects, draining$`))
  strictEqual(await counted(b), placedOnB + placed)

  // A move which cannot be received fails the command, as a drain which cannot complete does
  await redis.hset(`${cluster.keyPrefix}:objects:member:${c.memberId}`, 'draining', '1')
  result = await runCommand(t, a, cluster, command, ['--from', b.memberId, '--limit', '1'])
  deepStrictEqual(result.failures, ['1 Durable Objects were not moved.'])
  match(result.warnings[0], /was not moved: no other live member hosts its class\.$/)
  result = await runCommand(t, a, cluster, command, ['--from', b.memberId])
  match(result.failures[0], new RegExp(`^The member "${b.memberId}" of the application "objects" is draining, but \\d+ Durable Objects of the classes ${counterKeyId} have no other member to go to: 0 moved, 0 rebound\\.$`))
  await redis.hdel(`${cluster.keyPrefix}:objects:member:${a.memberId}`, 'draining')
  await redis.hdel(`${cluster.keyPrefix}:objects:member:${b.memberId}`, 'draining')
  await redis.hdel(`${cluster.keyPrefix}:objects:member:${c.memberId}`, 'draining')
  strictEqual((await call(a, `/counter/${own[0].name}/read`)).statusCode, 200)
})

test('wattpm leaves alone the Durable Objects which moved after it found them on the member', { skip }, async t => {
  process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `move-command-stale-${run}`)
  const cluster = await createCluster(t, 'durable-replicated')
  const [a, b, c] = await Promise.all([cluster.start(), cluster.start(), cluster.start()])
  const object = await findOwned(a, a, 'stale')
  const objectKey = `objects/${counterKeyId}/${object.id}`
  const registry = new ValkeyRegistry({ url: valkeyUrl, keyPrefix: cluster.keyPrefix, application: 'objects', commandTimeout: 1000, logger: { warn () {}, debug () {} } })
  t.after(() => registry.close())

  // Between the scan of the command and its move, another operation moves the object to c
  const { moveObject } = Mover.prototype
  t.after(() => { Mover.prototype.moveObject = moveObject })

  Mover.prototype.moveObject = async function (objectKey, to, options) {
    Mover.prototype.moveObject = moveObject
    strictEqual((await getJSON(c, `/move/${object.name}?to=${c.memberId}`)).outcome, 'moved')
    return moveObject.call(this, objectKey, to, options)
  }

  const result = await runCommand(t, a, cluster, command, ['--from', a.memberId, '--to', b.memberId, '--limit', '1'])
  deepStrictEqual(result.warnings, [`The Durable Object ${objectKey} was not moved to "${b.memberId}": it moved meanwhile.`])
  deepStrictEqual(result.failures, ['1 Durable Objects were not moved.'])
  strictEqual((await registry.getDestination(objectKey)).memberId, c.memberId)
  deepStrictEqual(location(await getJSON(a, `/counter/${object.name}/read`)), { value: 1, member: c.memberId })
})

test('wattpm resolves the classes against the catalog: a class created again, and a renamed one', { skip }, async t => {
  process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `move-command-catalog-${run}`)
  const cluster = await createCluster(t, 'durable-exports-replicated')
  const pipeline = { memberId: 'pipeline', port: 0, storage: join(fixturesDir, 'durable-exports-replicated') }
  const registry = new ValkeyRegistry({ url: valkeyUrl, keyPrefix: cluster.keyPrefix, application: 'objects', commandTimeout: 1000, logger: { warn () {}, debug () {} } })
  t.after(() => registry.close())

  // The deployments are applied in order: Counter and ChatRoom, then ChatRoom renamed to Room and Counter deleted,
  // then Counter created again. The configuration of the last one knows nothing of the rename, nor of the generation.
  for (const version of ['v1', 'v2', 'v4']) {
    process.env.PLT_TESTS_WRANGLER = `wrangler-${version}.jsonc`
    const result = await runCommand(t, pipeline, cluster, 'objects:durable-objects:apply', [], 'durable-exports-replicated')
    deepStrictEqual(result.failures, [], version)
  }

  const [a, b] = await Promise.all([cluster.start(), cluster.start()])
  const key = createApplicationKey(defaultSecret('objects'), 'objects')
  const counter = objectKeyOf('objects', catalogKeyId('objects', 'Counter', 2), idFromName(key, 'x'))

  // The members advertise the deployment the command admitted, third of the three applied
  strictEqual((await registry.getMember(a.memberId)).deployment.admission, 3)
  const room = objectKeyOf('objects', namespaceKeyId('objects', 'ChatRoom'), idFromName(key, 'lobby'))

  strictEqual((await getJSON(a, '/COUNTER/x/increment')).value, 1)
  strictEqual((await getJSON(a, '/ROOM/lobby/increment')).value, 1)
  const members = { [a.memberId]: a, [b.memberId]: b }
  const other = member => (member === a.memberId ? b : a)

  for (const [className, objectKey, name] of [['Counter', counter, 'x'], ['Room', room, 'lobby'], ['ChatRoom', room, 'lobby']]) {
    const from = (await registry.getDestination(objectKey)).memberId
    ok(members[from], `${objectKey} is not placed on a member`)
    const to = other(from)

    const result = await runCommand(t, a, cluster, command, ['--class', className, '--name', name, '--to', to.memberId], 'durable-exports-replicated')
    deepStrictEqual(result.failures, [], className)
    strictEqual(result.messages.length, 1)
    ok(result.messages[0].startsWith(`Moved the Durable Object "${className}" named "${name}" (${objectKey}) from "${from}" to "${to.memberId}": `), result.messages[0])
    strictEqual((await registry.getDestination(objectKey)).memberId, to.memberId)
  }

  strictEqual((await getJSON(b, '/COUNTER/x/read')).value, 1)
  strictEqual((await getJSON(b, '/ROOM/lobby/read')).value, 1)

  // Counter is deleted again, then a new ChatRoom is created, while Room keeps ChatRoom as a previous name: the class
  // reached by that name now is the new one, hosted by the members of the new deployment only
  // A member of the last deployment starts before the command admits it: it advertises the admission once it does,
  // without restarting (the fixture refreshes the catalog every 500 milliseconds)
  process.env.PLT_TESTS_WRANGLER = 'wrangler-v7.jsonc'
  const c = await cluster.start()
  strictEqual((await registry.getMember(c.memberId)).deployment.admission, null)

  for (const version of ['v5', 'v7']) {
    process.env.PLT_TESTS_WRANGLER = `wrangler-${version}.jsonc`
    const result = await runCommand(t, pipeline, cluster, 'objects:durable-objects:apply', [], 'durable-exports-replicated')
    deepStrictEqual(result.failures, [], version)
  }

  ok(await waitFor(async () => (await registry.getMember(c.memberId)).deployment.admission === 5), 'c does not advertise its admission')
  const d = await cluster.start()
  const chat = objectKeyOf('objects', catalogKeyId('objects', 'ChatRoom', 2), idFromName(key, 'x'))
  strictEqual((await getJSON(c, '/CHAT/x/increment')).value, 1)

  const from = (await registry.getDestination(chat)).memberId
  const to = from === c.memberId ? d : c
  let result = await runCommand(t, c, cluster, command, ['--class', 'ChatRoom', '--name', 'x', '--to', to.memberId], 'durable-exports-replicated')
  deepStrictEqual(result.failures, [])
  strictEqual(result.messages.length, 1)
  ok(result.messages[0].startsWith(`Moved the Durable Object "ChatRoom" named "x" (${chat}) from "${from}" to "${to.memberId}": `), result.messages[0])
  strictEqual((await registry.getDestination(chat)).memberId, to.memberId)
  strictEqual((await getJSON(c, '/CHAT/x/read')).value, 1)

  // The Room objects are not reached by their previous name anymore
  result = await runCommand(t, c, cluster, command, ['--class', 'ChatRoom', '--name', 'lobby', '--to', to.memberId], 'durable-exports-replicated')
  match(result.failures[0], new RegExp(`^The Durable Object "ChatRoom" named "lobby" \\(objects/${catalogKeyId('objects', 'ChatRoom', 2)}/.*was not moved .*: it was never activated`))
  strictEqual((await getJSON(c, '/ROOM/lobby/read')).value, 1)
})

test('wattpm resolves a class by its current name before the previous names of the others', { skip }, async t => {
  process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `move-command-migrations-${run}`)
  process.env.PLT_TESTS_WRANGLER = 'wrangler-v3.jsonc'
  const cluster = await createCluster(t, 'durable-migrations-replicated')
  const [a, b] = await Promise.all([cluster.start(), cluster.start()])
  const registry = new ValkeyRegistry({ url: valkeyUrl, keyPrefix: cluster.keyPrefix, application: 'objects', commandTimeout: 1000, logger: { warn () {}, debug () {} } })
  t.after(() => registry.close())

  // The migrations created Counter and Tally, then renamed Counter to Ledger and Tally to Counter: Ledger keeps the
  // key of the original Counter, and Counter the one of Tally
  const key = createApplicationKey(defaultSecret('objects'), 'objects')
  const counter = objectKeyOf('objects', namespaceKeyId('objects', 'Tally'), idFromName(key, 'x'))
  const ledger = objectKeyOf('objects', namespaceKeyId('objects', 'Counter'), idFromName(key, 'y'))
  strictEqual((await getJSON(a, '/COUNTER/x/increment')).value, 1)
  strictEqual((await getJSON(a, '/LEDGER/y/increment')).value, 1)
  const members = { [a.memberId]: a, [b.memberId]: b }

  for (const [className, objectKey, name] of [['Counter', counter, 'x'], ['Tally', counter, 'x'], ['Ledger', ledger, 'y']]) {
    const from = (await registry.getDestination(objectKey)).memberId
    ok(members[from], `${objectKey} is not placed on a member`)
    const to = from === a.memberId ? b : a

    const result = await runCommand(t, a, cluster, command, ['--class', className, '--name', name, '--to', to.memberId], 'durable-migrations-replicated')
    deepStrictEqual(result.failures, [], className)
    strictEqual(result.messages.length, 1)
    ok(result.messages[0].startsWith(`Moved the Durable Object "${className}" named "${name}" (${objectKey}) from "${from}" to "${to.memberId}": `), result.messages[0])
    strictEqual((await registry.getDestination(objectKey)).memberId, to.memberId)
  }

  // The previous name of Ledger reaches the current Counter, where y does not exist
  const result = await runCommand(t, a, cluster, command, ['--class', 'Counter', '--name', 'y', '--to', b.memberId], 'durable-migrations-replicated')
  match(result.failures[0], new RegExp(`^The Durable Object "Counter" named "y" \\(objects/${namespaceKeyId('objects', 'Tally')}/.*: it was never activated`))
  strictEqual((await getJSON(b, '/COUNTER/x/read')).value, 1)
  strictEqual((await getJSON(b, '/LEDGER/y/read')).value, 1)
})

test('wattpm builds the index of the Durable Objects of each member, which the status reports', { skip }, async t => {
  process.env.PLT_TESTS_REPLICA_URL = await backend.isolate(t, backend.url, `index-command-${run}`)
  const cluster = await createCluster(t, 'durable-replicated')
  const [a, b] = await Promise.all([cluster.start(), cluster.start()])
  const redis = new Redis(valkeyUrl)
  t.after(() => redis.quit())
  const marker = `${cluster.keyPrefix}:objects:owned-index`

  // The members build the index when they start
  ok(await waitFor(() => redis.exists(marker)), 'The index was not built')
  const own = await Promise.all(Array.from({ length: 3 }, (_, i) => findOwned(b, a, `index-${i}`)))
  const objectKeys = own.map(object => `objects/${counterKeyId}/${object.id}`).sort()
  deepStrictEqual((await redis.smembers(`${cluster.keyPrefix}:objects:owned:${a.memberId}`)).sort(), objectKeys)

  // Without the marker, the status counts the objects by scanning, and says so
  await redis.del(marker)
  let result = await runCommand(t, a, cluster, statusCommand, [])
  match(result.messages.find(message => message.startsWith(`  ${a.memberId}: `)), / 3 Durable Objects$/)
  ok(result.messages.some(message => message.includes('is not built yet')), 'The status does not report the index')

  result = await runCommand(t, a, cluster, 'objects:durable-objects:rebuild-index', [])
  deepStrictEqual(result.failures, [])
  // The objects placed on b while looking for those of a are indexed too
  deepStrictEqual(result.messages.length, 1)
  match(result.messages[0], /^Indexed the \d+ placed Durable Objects of the application "objects" by member: 0 stale entries removed\.$/)
  deepStrictEqual(result.warnings, [])
  strictEqual(await redis.exists(marker), 1)

  result = await runCommand(t, a, cluster, statusCommand, [])
  match(result.messages.find(message => message.startsWith(`  ${a.memberId}: `)), / 3 Durable Objects$/)
  ok(!result.messages.some(message => message.includes('is not built yet')), 'The status reports the index as missing')
})
