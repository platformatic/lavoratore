import { schemaComponents as basicSchemaComponents } from '@platformatic/basic'
import { schemaComponents as utilsSchemaComponents } from '@platformatic/foundation'
import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'

export const packageJson = JSON.parse(readFileSync(resolve(import.meta.dirname, '../package.json'), 'utf8'))
export const version = packageJson.version

export const caposquadra = {
  type: 'object',
  properties: {
    commandTimeout: {
      description: 'Milliseconds after which a Valkey command fails.',
      type: 'integer',
      minimum: 100,
      default: 2000
    }
  },
  default: {},
  additionalProperties: false
}

export const schemaComponents = { caposquadra }

export const schema = {
  $id: `https://schemas.platformatic.dev/@platformatic/lavoratore-caposquadra/${version}.json`,
  $schema: 'http://json-schema.org/draft-07/schema#',
  title: 'Platformatic Lavoratore Caposquadra Config',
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
    caposquadra
  },
  additionalProperties: false
}

/* c8 ignore next 3 */
if (process.argv[1] === import.meta.filename) {
  console.log(JSON.stringify(schema, null, 2))
}
