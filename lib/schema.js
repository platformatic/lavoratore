import { schemaComponents as basicSchemaComponents } from '@platformatic/basic'
import { schemaComponents as utilsSchemaComponents } from '@platformatic/foundation'
import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'

export const packageJson = JSON.parse(readFileSync(resolve(import.meta.dirname, '../package.json'), 'utf8'))
export const version = packageJson.version

const classList = { type: 'array', items: { type: 'string' } }

export const durableObjects = {
  description: 'Durable Objects bindings, hosted classes and storage.',
  type: 'object',
  properties: {
    bindings: {
      description:
        'Durable Object namespace bindings, mapping the binding name to a class name, or to an object with the class name and the ID of the application hosting it. Merged with the "durable_objects.bindings" property of the Wrangler configuration file.',
      type: 'object',
      additionalProperties: {
        anyOf: [
          { type: 'string' },
          {
            type: 'object',
            properties: {
              className: { type: 'string' },
              application: {
                description: 'The ID of the application which exports the class. Defaults to the current application.',
                type: 'string'
              }
            },
            required: ['className'],
            additionalProperties: false
          }
        ]
      }
    },
    migrations: {
      description:
        'The migrations which create, rename and delete the classes hosted by this application. Overrides the "migrations" property of the Wrangler configuration file.',
      type: 'array',
      items: {
        type: 'object',
        properties: {
          tag: { type: 'string' },
          new_sqlite_classes: classList,
          new_classes: classList,
          renamed_classes: {
            type: 'array',
            items: {
              type: 'object',
              properties: { from: { type: 'string' }, to: { type: 'string' } },
              required: ['from', 'to'],
              additionalProperties: false
            }
          },
          deleted_classes: classList
        },
        required: ['tag'],
        additionalProperties: false
      }
    },
    storage: {
      type: 'object',
      properties: {
        path: {
          description: 'The folder where the objects databases are stored, relative to the application root.',
          type: 'string',
          default: '.lavoratore/durable-objects'
        }
      },
      additionalProperties: false
    },
    placement: {
      type: 'object',
      properties: {
        type: {
          description: 'How objects are placed. Only "local", which places them on the threads of the current process, is supported.',
          type: 'string',
          enum: ['local'],
          default: 'local'
        },
        leaseTtl: {
          description: 'Milliseconds after which the lease of an object expires if its owner does not renew it.',
          type: 'integer',
          minimum: 100,
          default: 10000
        }
      },
      additionalProperties: false
    },
    idleTimeout: {
      description: 'Milliseconds of inactivity after which an object is evicted from memory.',
      type: 'integer',
      minimum: 0,
      default: 70000
    },
    secret: {
      description:
        'The secret used to derive and validate object IDs. When missing, IDs are derived from the application ID and can be forged.',
      type: 'string'
    }
  },
  additionalProperties: false
}

export const lavoratore = {
  type: 'object',
  properties: {
    configFile: {
      description: 'The Wrangler configuration file. Defaults to wrangler.json, wrangler.jsonc or wrangler.toml.',
      type: 'string'
    },
    environment: {
      description: 'The Wrangler environment to use.',
      type: 'string'
    },
    main: {
      description:
        'The Worker entrypoint. Overrides the "main" property of the Wrangler configuration file. When missing in both, it is autodetected.',
      type: 'string'
    },
    vars: {
      description: 'Additional environment variables exposed to the Worker via the env object.',
      type: 'object',
      additionalProperties: { type: 'string' }
    },
    services: {
      description:
        'Service bindings, mapping the binding name to the ID of a Watt application. Merged with the "services" property of the Wrangler configuration file.',
      type: 'object',
      additionalProperties: {
        anyOf: [
          { type: 'string' },
          {
            type: 'object',
            properties: {
              service: { type: 'string' },
              entrypoint: {
                description: 'The named entrypoint exported by the application, used for RPC calls.',
                type: 'string'
              }
            },
            required: ['service'],
            additionalProperties: false
          }
        ]
      }
    },
    workerLoaders: {
      description:
        'Names of the Worker Loader bindings, used to create dynamic Workers. Merged with the "worker_loaders" property of the Wrangler configuration file.',
      type: 'array',
      items: { type: 'string' }
    },
    dynamicWorkerIdleTimeout: {
      description: 'Milliseconds after which an idle dynamic Worker is stopped. Set to 0 to never stop them.',
      type: 'integer',
      minimum: 0,
      default: 60000
    },
    crons: {
      description: 'Cron triggers. Overrides the "triggers.crons" property of the Wrangler configuration file.',
      type: 'array',
      items: { type: 'string' }
    },
    durableObjects
  },
  default: {},
  additionalProperties: false
}

const server = structuredClone(utilsSchemaComponents.server)
delete server.properties.http2

export const schemaComponents = { lavoratore, durableObjects }

export const schema = {
  $id: `https://schemas.platformatic.dev/@platformatic/lavoratore/${version}.json`,
  $schema: 'http://json-schema.org/draft-07/schema#',
  title: 'Platformatic Lavoratore Config',
  type: 'object',
  properties: {
    $schema: {
      type: 'string'
    },
    module: {
      type: 'string'
    },
    logger: utilsSchemaComponents.logger,
    server,
    watch: basicSchemaComponents.watch,
    application: basicSchemaComponents.buildableApplication,
    runtime: utilsSchemaComponents.wrappedRuntime,
    lavoratore
  },
  additionalProperties: false
}

/* c8 ignore next 3 */
if (process.argv[1] === import.meta.filename) {
  console.log(JSON.stringify(schema, null, 2))
}
