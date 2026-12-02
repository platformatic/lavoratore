import { schemaComponents as basicSchemaComponents } from '@platformatic/basic'
import { schemaComponents as utilsSchemaComponents } from '@platformatic/foundation'
import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'

export const packageJson = JSON.parse(readFileSync(resolve(import.meta.dirname, '../package.json'), 'utf8'))
export const version = packageJson.version

export const replication = {
  type: 'object',
  properties: {
    snapshotTxids: {
      description: 'Number of transactions after which a database is snapshotted.',
      type: 'integer',
      minimum: 1,
      default: 1000
    },
    snapshotInterval: {
      description: 'Milliseconds after which a database which changed is snapshotted.',
      type: 'integer',
      minimum: 1000,
      default: 86400000
    },
    batchUploads: {
      description: 'With a Postgres replica, whether the changes of the objects which wait for their upload are uploaded together, in one transaction, when several wait. A change which waits for nothing is uploaded as it comes.',
      type: 'boolean',
      default: true
    },
    retention: {
      description:
        'Whether to delete the files which are not needed to restore the latest snapshot. Defaults to true with Postgres replicas and false with S3 replicas, whose deletions are not fenced: a former owner pausing at the wrong time could delete files which the current owner needs.',
      type: 'boolean'
    },
    maxReleaseSnapshots: {
      description:
        'Number of databases which may wait open, after their Durable Object left the memory, for the snapshot taken when a database is released. Past it a database is closed as soon as its last changes are uploaded, without that snapshot: nothing is lost, and restoring it reads the transactions since its previous snapshot. It bounds the memory held by the objects which were evicted. With 0 no snapshot is taken at the release.',
      type: 'integer',
      minimum: 0,
      default: 100
    },
    maxRestoreBytes: {
      description:
        'Bytes of the databases being restored on the Watt instance above which it takes no more Durable Objects which have to be restored at once, i.e. those in use moved by the rebalancer or by a drain: they stay on their Watt instance until restores end. The restores an event starts are counted and never delayed. A database larger than the limit, or whose size is not known, is restored alone. Without it, or with 0, there is no limit.',
      type: 'integer',
      minimum: 0,
      default: 0
    },
    pagedRestore: {
      description:
        'Restores large databases page by page, on demand: the object starts once its schema is restored, its queries wait for the pages they read, and the other pages are restored in the background. It uses @platformatic/sqlite-js-stream-paged-vfs, and restores fully where it cannot load (an unsupported platform, or the permission model of Node.js).',
      type: 'object',
      properties: {
        enabled: {
          description: 'Whether to restore large databases page by page.',
          type: 'boolean',
          default: true
        },
        minSize: {
          description: 'Size of the replica files to read, in bytes, from which a database is restored page by page.',
          type: 'integer',
          minimum: 0,
          default: 67108864
        },
        readAhead: {
          description: 'Number of pages read with each page a query waits for.',
          type: 'integer',
          minimum: 1,
          default: 32
        },
        timeout: {
          description: 'Milliseconds a query waits for a page before failing, which resets the object.',
          type: 'integer',
          minimum: 1000,
          default: 30000
        }
      },
      default: {},
      additionalProperties: false
    }
  },
  default: {},
  additionalProperties: false
}

export const schemaComponents = { replication }

export const schema = {
  $id: `https://schemas.platformatic.dev/@platformatic/lavoratore-replication/${version}.json`,
  $schema: 'http://json-schema.org/draft-07/schema#',
  title: 'Platformatic Lavoratore Replication Config',
  type: 'object',
  properties: {
    $schema: {
      type: 'string'
    },
    module: {
      type: 'string'
    },
    logger: utilsSchemaComponents.logger,
    application: basicSchemaComponents.application,
    runtime: utilsSchemaComponents.wrappedRuntime,
    replication
  },
  additionalProperties: false
}

/* c8 ignore next 3 */
if (process.argv[1] === import.meta.filename) {
  console.log(JSON.stringify(schema, null, 2))
}
