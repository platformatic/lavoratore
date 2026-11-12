import { deepStrictEqual, rejects, strictEqual } from 'node:assert'
import { test } from 'node:test'
import { Replication } from '../lib/durable/replication.js'

// The messaging of the runtime, as seen by a thread: the workers of the other applications are announced to it
function createMessaging () {
  const workers = new Map()
  const listeners = new Set()
  const sent = []

  return {
    sent,
    announce (application, count) {
      workers.set(application, Array.from({ length: count }, (_, i) => ({ id: `${application}:${i}` })))

      for (const listener of listeners) {
        listener()
      }
    },
    getWorkers (application) {
      return workers.get(application) ?? []
    },
    onWorkersChange (listener) {
      listeners.add(listener)
      return () => listeners.delete(listener)
    },
    async send (application, name, message) {
      sent.push({ application, name, message })
      return { document: null, version: null }
    },
    get listeners () {
      return listeners.size
    }
  }
}

test('messages wait for the workers of the replication application to be announced', async () => {
  const messaging = createMessaging()
  const replication = new Replication({ application: 'lavoratore-replication', url: 'postgres://host/db', messaging })

  let loaded = false
  const loading = replication.loadCatalog('app').then(result => {
    loaded = true
    return result
  })

  await new Promise(resolve => setImmediate(resolve))
  strictEqual(loaded, false)
  deepStrictEqual(messaging.sent, [])

  // Another application is announced first, then the replication one
  messaging.announce('other', 1)
  await new Promise(resolve => setImmediate(resolve))
  strictEqual(loaded, false)

  messaging.announce('lavoratore-replication', 1)
  deepStrictEqual(await loading, { document: null, version: null })
  deepStrictEqual(messaging.sent, [{ application: 'lavoratore-replication', name: 'loadCatalog', message: { url: 'postgres://host/db', application: 'app' } }])
  strictEqual(messaging.listeners, 0)

  // Once announced, messages are sent right away
  await replication.loadCatalog('app')
  strictEqual(messaging.sent.length, 2)
})

test('messages fail as unavailable when the replication application does not show up in time', async () => {
  const messaging = createMessaging()
  const replication = new Replication({ application: 'lavoratore-replication', url: 'postgres://host/db', messaging, workersTimeout: 50 })

  await rejects(replication.loadCatalog('app'), {
    code: 'PLT_LAVORATORE_DO_UNAVAILABLE',
    message: 'Cannot load the Durable Objects catalog of the application "app": the application "lavoratore-replication" is not running. Add @platformatic/lavoratore-replication to the applications of the Watt instance'
  })
  strictEqual(messaging.listeners, 0)
  deepStrictEqual(messaging.sent, [])
})
