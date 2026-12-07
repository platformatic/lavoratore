import { parseArgs } from '@platformatic/foundation'
import { loadApplicationsCommands } from '@platformatic/runtime'
import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { mkdtemp, readdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { Redis } from 'iovalkey'
import { request } from 'undici'
import { namespaceKeyId } from '../lib/durable/ids.js'
import { createCluster, getJSON as getMemberJSON, valkeyUrl, waitFor } from './cluster.js'
import { createRuntime, fixturesDir, linkPackage } from './helper.js'

const command = 'objects:durable-objects:rebuild-alarms'
const alarmedKeyId = namespaceKeyId('objects', 'Alarmed')

async function getJSON (url, path) {
  const { statusCode, body } = await request(url + path)
  const payload = await body.json()
  strictEqual(statusCode, 200, JSON.stringify(payload))
  return payload
}

// The objects of a running runtime write to these databases while the test reads them: the busy timeout makes a read
// wait for the writer, instead of failing with "database is locked"
function query (path, sql) {
  const db = new DatabaseSync(path, { timeout: 5000 })

  try {
    return db.prepare(sql).all()
  } finally {
    db.close()
  }
}

// The alarms stored in the databases of the Alarmed objects, read without activating them
async function storedAlarms (storage) {
  const folder = join(storage, 'objects', alarmedKeyId)
  const alarms = {}

  for (const entry of await readdir(folder, { recursive: true })) {
    if (entry.endsWith('.sqlite')) {
      const [row] = query(join(folder, entry), "SELECT value FROM _plt_meta WHERE key = 'alarm'")
      alarms[entry.slice(3, -'.sqlite'.length)] = row?.value ?? null
    }
  }

  return alarms
}

// Moves the alarms stored in the databases to the past, so that they are due when the application starts again
async function makeAlarmsDue (storage) {
  const folder = join(storage, 'objects', alarmedKeyId)
  const time = Date.now() - 1000

  for (const entry of await readdir(folder, { recursive: true })) {
    if (entry.endsWith('.sqlite')) {
      query(join(folder, entry), `UPDATE _plt_meta SET value = ${time} WHERE key = 'alarm' RETURNING value`)
    }
  }
}

// Runs the command as wattpm does: it finds it with loadApplicationsCommands, from the folder of the runtime
async function runCommand (t, fixture) {
  await linkPackage()

  const cwd = process.cwd()
  process.chdir(join(fixturesDir, fixture))
  t.after(() => process.chdir(cwd))

  const { commands, applications } = await loadApplicationsCommands()
  process.chdir(cwd)

  ok(commands[command], `The ${command} command was not found`)

  const messages = []
  const logger = { info: message => messages.push(message), debug () {}, warn () {}, error () {} }
  const failures = []

  await commands[command](logger, applications[command].config, [], {
    application: applications[command],
    parseArgs,
    logFatalError: (_, message) => failures.push(message)
  })

  deepStrictEqual(failures, [])
  return messages
}

test('the alarm index of the local placement is rebuilt from the databases of the objects', async t => {
  const storage = await mkdtemp(join(tmpdir(), 'lavoratore-do-'))
  process.env.PLT_TESTS_DO_STORAGE = storage

  // after hooks run in the order they were added, so this one runs before the ones createRuntime adds: it closes the
  // runtimes itself, since Windows cannot delete the databases they keep open
  const runtimes = []
  t.after(async () => {
    await Promise.all(runtimes.map(({ runtime }) => runtime.close()))
    await rm(storage, { recursive: true, force: true, maxRetries: 10 })
  })

  // Two objects with an alarm, one which already ran its alarm, and one of another class
  const first = await createRuntime(t, 'durable')
  runtimes.push(first)
  deepStrictEqual(await getJSON(first.url, '/objects/alarm/first/schedule?delay=600000'), { scheduled: true })
  deepStrictEqual(await getJSON(first.url, '/objects/alarm/second/schedule?delay=600000'), { scheduled: true })
  deepStrictEqual(await getJSON(first.url, '/objects/alarm/done/schedule?delay=0'), { scheduled: true })
  await getJSON(first.url, '/objects/counter/plain/increment')

  ok(await waitFor(async () => (await getJSON(first.url, '/objects/alarm/done/status')).alarm === null), 'The alarm did not run')
  await first.runtime.close()
  await makeAlarmsDue(storage)

  const registry = join(storage, 'registry.db')
  const alarms = await storedAlarms(storage)
  const scheduled = Object.values(alarms).filter(time => time !== null).sort()
  strictEqual(scheduled.length, 2)

  // The index is lost
  query(registry, 'DELETE FROM alarms')

  deepStrictEqual(await runCommand(t, 'durable'), [
    'Scanned 4 Durable Objects of the application "objects": 2 with an alarm, 2 index entries rebuilt.'
  ])

  const index = query(registry, 'SELECT application, namespace, id, time, due, retry, claimed_until FROM alarms ORDER BY time')
  deepStrictEqual(
    index.map(({ application, namespace, time, due, retry, claimed_until: claimed }) => ({ application, namespace, time, due, retry, claimed })),
    scheduled.map(time => ({ application: 'objects', namespace: 'Alarmed', time, due: time, retry: 0, claimed: null }))
  )

  deepStrictEqual(Object.fromEntries(index.map(({ id, time }) => [id, time])), Object.fromEntries(Object.entries(alarms).filter(([, time]) => time !== null)))

  // Existing entries are kept
  deepStrictEqual(await runCommand(t, 'durable'), [
    'Scanned 4 Durable Objects of the application "objects": 2 with an alarm, 0 index entries rebuilt.'
  ])

  // The alarms run without the objects being called
  runtimes.push(await createRuntime(t, 'durable'))

  ok(
    await waitFor(async () => Object.values(await storedAlarms(storage)).every(time => time === null), 20000),
    'The alarms did not run'
  )
})

test('the alarm index of the coordinator placement is rebuilt in Valkey', { skip: !valkeyUrl ? 'PLT_TESTS_VALKEY_URL is not set' : process.platform !== 'linux' ? 'Linux only' : false }, async t => {
  const cluster = await createCluster(t)
  const member = await cluster.start()

  for (const name of ['first', 'second']) {
    await getMemberJSON(member, `/alarm/${name}/schedule?delay=600000`)
  }

  await member.close()
  await makeAlarmsDue(member.storage)

  const alarms = await storedAlarms(member.storage)
  strictEqual(Object.values(alarms).filter(time => time !== null).length, 2)

  // The index is lost
  const redis = new Redis(valkeyUrl)
  t.after(() => redis.quit())

  const prefix = `${cluster.keyPrefix}:objects:do:`
  const keys = await redis.keys(`${prefix}alarm*`)
  strictEqual(keys.length, 3)
  await redis.del(...keys)

  // The command reads the configuration of the member, as it would run in its pod
  Object.assign(process.env, {
    PLT_TESTS_KEY_PREFIX: cluster.keyPrefix,
    PLT_TESTS_MEMBER_ID: member.memberId,
    PLT_TESTS_DO_PORT: String(member.port),
    PLT_TESTS_DO_STORAGE: member.storage
  })

  deepStrictEqual(await runCommand(t, 'durable-cluster'), [
    'Scanned 2 Durable Objects of the application "objects": 2 with an alarm, 2 index entries rebuilt.'
  ])

  const index = await redis.zrange(`${prefix}alarms`, 0, -1, 'WITHSCORES')
  const expected = Object.entries(alarms)
  deepStrictEqual(
    Object.fromEntries(Array.from({ length: index.length / 2 }, (_, i) => [index[2 * i], index[2 * i + 1]])),
    Object.fromEntries(expected.map(([id, time]) => [`objects/${alarmedKeyId}/${id}`, String(time)]))
  )

  for (const [id, time] of expected) {
    deepStrictEqual(await redis.hgetall(`${prefix}alarm:objects/${alarmedKeyId}/${id}`), { namespace: 'Alarmed', id, time: String(time), retry: '0' })
  }

  // The alarms run on the member when it restarts, without the objects being called
  await cluster.start({ memberId: member.memberId, port: member.port, storage: member.storage })

  ok(
    await waitFor(async () => Object.values(await storedAlarms(member.storage)).every(time => time === null), 30000),
    'The alarms did not run'
  )
})
