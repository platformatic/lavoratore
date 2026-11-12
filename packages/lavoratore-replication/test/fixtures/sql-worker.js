import { runCheckpoint } from '@platformatic/sqlite-js-stream'
import { DatabaseSync } from 'node:sqlite'
import { parentPort, workerData } from 'node:worker_threads'

// Opens a database as a Durable Object host does, on another thread than the replicator, which serves the pages of a
// database restored page by page. The database is opened by the first message, so that the worker can start before
// the database is restored. Messages: { id, sql } replies { id, rows }, { id, exec } replies { id }, and
// { id, checkpoint } runs the checkpoint of the token and replies { id, rows: [checkpointed] }, and { id, close: true }
// closes the database. Failures reply { id, error }. With workerData.started, a shared Int32Array,
// its first element is set (and notified) when a query starts, once the database is open.
let db = null
const started = workerData.started ?? null

function open () {
  if (!db) {
    db = new DatabaseSync(workerData.uri)
    db.exec('PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0')
  }

  return db
}

parentPort.on('message', ({ id, sql, exec, checkpoint, close }) => {
  try {
    if (close) {
      db?.close()
      parentPort.postMessage({ id })
    } else if (checkpoint) {
      parentPort.postMessage({ id, rows: [runCheckpoint(open(), checkpoint, 'TRUNCATE')] })
    } else if (exec) {
      open().exec(exec)
      parentPort.postMessage({ id })
    } else {
      const statement = open().prepare(sql)

      if (started) {
        Atomics.store(started, 0, 1)
        Atomics.notify(started, 0)
      }

      parentPort.postMessage({ id, rows: statement.all() })
    }
  } catch (err) {
    parentPort.postMessage({ id, error: err.message })
  }
})
