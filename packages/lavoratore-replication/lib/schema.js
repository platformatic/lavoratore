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
    retention: {
      description:
        'Whether to delete the files which are not needed to restore the latest snapshot. Defaults to true with Postgres replicas and false with S3 replicas, whose deletions are not fenced: a former owner pausing at the wrong time could delete files which the current owner needs.',
      type: 'boolean'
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
