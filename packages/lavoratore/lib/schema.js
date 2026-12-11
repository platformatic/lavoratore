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
        },
        replica: {
          description:
            'The URL every object is replicated to: a Postgres URL, i.e. "postgres://user:password@host/database", whose "schema" and "tablePrefix" query parameters set where the tables are created, or an S3 URL, i.e. "s3://bucket/prefix", whose "region", "endpoint" and "forcePathStyle" query parameters configure S3-compatible stores. S3 credentials come from the standard AWS environment variables, files and roles. Requires the replication application.',
          type: 'string'
        },
        synchronous: {
          description: 'SQLite synchronous mode for object databases. Defaults to "NORMAL" with "storage.replica" and "FULL" otherwise. "NORMAL" requires a replica.',
          type: 'string',
          enum: ['FULL', 'NORMAL']
        },
        replication: {
          description: 'The ID of the application running @platformatic/lavoratore-replication.',
          type: 'string',
          default: 'lavoratore-replication'
        },
        confirmation: {
          description:
            'What confirms a write of a replicated object. "replica": its upload to the replica. "followers": another member which saved it, or its upload, whichever comes first; the uploads go on in the background, and the next owner of an object recovers what its follower holds. It needs the "coordinator" placement, a Postgres replica, and the switch of the application to be on, see the "durable-objects:followers" command. Experimental: a member which is removed while it follows leaves objects which cannot start.',
          enum: ['replica', 'followers'],
          default: 'replica'
        },
        followers: {
          description: 'The limits of the confirmation of the writes on a follower.',
          type: 'object',
          properties: {
            maxFileSize: {
              description: 'The largest changes of a turn, in bytes, which are sent to the follower: larger ones wait for the replica.',
              type: 'integer',
              minimum: 1,
              default: 16777216
            },
            maxPending: {
              description: 'The changes of one object, in bytes, its follower holds while they are not uploaded: past it, the writes wait for the replica.',
              type: 'integer',
              minimum: 1,
              default: 67108864
            }
          },
          additionalProperties: false
        }
      },
      additionalProperties: false
    },
    placement: {
      type: 'object',
      properties: {
        type: {
          description:
            'How objects are placed. "local" places them on the threads of the current process. "coordinator" places them across all the Watt instances running the application, using Valkey.',
          type: 'string',
          enum: ['local', 'coordinator'],
          default: 'local'
        },
        leaseTtl: {
          description: 'Milliseconds after which the lease of an object expires if its owner does not renew it.',
          type: 'integer',
          minimum: 100,
          default: 10000
        },
        redis: {
          description: 'The URL of the Valkey (or Redis) server. Required by the "coordinator" placement.',
          type: 'string'
        },
        keyPrefix: {
          description: 'The prefix of the Valkey keys. The application ID is appended to it.',
          type: 'string',
          default: 'lavoratore'
        },
        memberId: {
          description:
            'The stable identity of this Watt instance. It must not change across restarts when the storage is local, i.e. the name of a StatefulSet pod. Defaults to the hostname.',
          type: 'string'
        },
        address: {
          description:
            'The URL other Watt instances use to reach this one, i.e. "ws://pod-0.objects:3043". Defaults to the first external IPv4 address, the pod IP in Kubernetes, and the listening port.',
          type: 'string'
        },
        listen: {
          description: 'The internal listener for the traffic between Watt instances. It must not be exposed publicly.',
          type: 'object',
          properties: {
            host: { type: 'string', default: '0.0.0.0' },
            port: { anyOf: [{ type: 'integer' }, { type: 'string' }], default: 3043 }
          },
          additionalProperties: false
        },
        connectTimeout: {
          description:
            'Milliseconds to connect to another Watt instance, after which the call fails and is retried. It bounds the calls to an instance which died, until its record expires.',
          type: 'integer',
          minimum: 100,
          default: 2000
        },
        strategy: {
          description: 'How the Watt instance of a new object is chosen.',
          type: 'string',
          enum: ['least-loaded', 'round-robin', 'random'],
          default: 'least-loaded'
        },
        caposquadra: {
          description:
            'The ID of the application running @platformatic/lavoratore-caposquadra, which refreshes the record of the Watt instance and delivers the alarms for all its Lavoratore applications. When the Watt instance has no such application, every thread does it. Defaults to "lavoratore-caposquadra".',
          type: 'string'
        },
        ttl: {
          description: 'Seconds after which a Watt instance which stopped refreshing its record is considered dead.',
          type: 'integer',
          minimum: 1,
          default: 30
        },
        orphanPolicy: {
          description:
            'What happens to the objects of a dead Watt instance. "wait" makes them unavailable until it returns. "reassign" moves them to another instance with empty storage. "restore" moves them to another instance, which restores them from the replica. Defaults to "restore" when "storage.replica" is set, and to "wait" otherwise.',
          type: 'string',
          enum: ['wait', 'reassign', 'restore']
        },
        drainOnStop: {
          description:
            'Whether a stopping Watt instance moves its objects to the other instances, which restore them from the replica, instead of leaving them until its record expires. Requires "storage.replica".',
          type: 'boolean',
          default: true
        },
        drainTimeout: {
          description: 'Milliseconds a stopping Watt instance spends moving its objects, after which it stops with the objects left. Keep it below the graceful shutdown timeout of the runtime.',
          type: 'integer',
          minimum: 0,
          default: 10000
        },
        staged: {
          description:
            'Whether the Watt instance starts staged, i.e. receives no objects until it is promoted with the "plt:lavoratore:promote" message: until then its objects stay on the other instances, which its workers forward the calls to. A deployment context which says that the version is staged, in the PLT_DEPLOYMENT_CONTEXT variable, stages it whatever this says. Defaults to false.',
          type: 'boolean'
        },
        promoted: {
          description: 'The former name of "staged", with the opposite meaning: false starts the Watt instance staged. Use "staged".',
          type: 'boolean',
          deprecated: true
        },
        objectsIndex: {
          description:
            'Whether the objects of each class are indexed in Valkey, by name, to be listed and searched without asking every Watt instance. The index takes some hundreds of bytes of Valkey per object which was ever activated: turn it off for an application with more objects than its Valkey should hold.',
          type: 'boolean',
          default: true
        },
        rebalance: {
          description: 'How the objects are moved between the Watt instances to spread them evenly, and away from the draining ones and the older deployments. Requires "storage.replica".',
          type: 'object',
          properties: {
            enabled: { description: 'Whether the objects are rebalanced. Defaults to true with "storage.replica".', type: 'boolean', default: true },
            policy: { description: 'The policy which plans the moves: "even" spreads the objects of each class by their number, "load" also spreads the load of the objects in use, i.e. the CPU time of their events.', type: 'string', enum: ['even', 'load'], default: 'even' },
            interval: { description: 'Milliseconds between two rounds of moves.', type: 'integer', minimum: 100, default: 30000 },
            tolerance: { description: 'The share of the mean number of objects per instance within which the instances are left alone.', type: 'number', minimum: 0, default: 0.2 },
            maxMovesPerRound: { description: 'The objects in memory moved per round, for all the classes together: each is restored on its new Watt instance.', type: 'integer', minimum: 1, default: 20 },
            maxInactiveMovesPerRound: { description: 'The objects moved per round in all, with the ones which are not in memory: only their placement moves. At least "maxMovesPerRound".', type: 'integer', minimum: 1, default: 200 },
            maxReliefMovesPerRound: { description: 'The objects moved per round, on top of "maxMovesPerRound", from the Watt instances which are saturated, i.e. hold as many objects as they may, to the ones with room.', type: 'integer', minimum: 1, default: 100 },
            minMembers: { description: 'The number of live instances below which nothing is rebalanced.', type: 'integer', minimum: 1, default: 2 },
            cooldown: { description: 'Milliseconds after a move during which the object is not moved again by the rebalancer.', type: 'integer', minimum: 0, default: 300000 },
            minLoad: { description: 'With the "load" policy, the difference of load between two instances, in cores, below which they are left alone.', type: 'number', minimum: 0, default: 0.05 },
            busyUtilization: { description: 'The event loop utilization of its busiest thread above which a Watt instance is busy: a busy instance, or one whose utilization is not known, receives no Durable Object in use from the rebalancer and is avoided by the drains.', type: 'number', minimum: 0, maximum: 1, default: 0.8 },
            activeObjects: {
              description: 'During ordinary balancing, the default mode ("idle") skips objects with an event in flight or an open WebSocket. "keep" skips all objects in memory. "move" also allows busy objects to move. The source rechecks activity before each move. An object that becomes busy during handoff can still move. Evacuation ignores this setting.',
              type: 'string',
              enum: ['move', 'idle', 'keep'],
              default: 'idle'
            }
          },
          additionalProperties: false
        }
      },
      additionalProperties: false
    },
    limits: {
      description:
        'The limits of each object, which are those of SQLite-backed Durable Objects on Cloudflare by default. false disables them all, and null disables one.',
      anyOf: [
        { type: 'boolean', const: false },
        {
          type: 'object',
          properties: {
            maxStorageBytes: { description: 'Bytes of storage of an object. Writes fail with "database or disk is full" once it is full. Default: 10 GiB.', type: ['integer', 'null'], minimum: 1 },
            maxValueBytes: { description: 'Bytes of a key plus its value in the key-value API. Default: 2 MiB.', type: ['integer', 'null'], minimum: 1 },
            maxRowBytes: { description: 'Bytes of a row, string or BLOB in SQL. Default: 2 MiB.', type: ['integer', 'null'], minimum: 1 },
            maxStatementLength: { description: 'Bytes of an SQL statement. Default: 100 KiB.', type: ['integer', 'null'], minimum: 1 },
            maxBoundParameters: { description: 'Bound parameters of an SQL statement. Default: 100.', type: ['integer', 'null'], minimum: 1 },
            maxColumns: { description: 'Columns of an SQL table, index, view or result. Default: 100.', type: ['integer', 'null'], minimum: 1 },
            maxFunctionArguments: { description: 'Arguments of an SQL function. Default: 32.', type: ['integer', 'null'], minimum: 1 },
            maxLikePatternLength: { description: 'Bytes of an SQL LIKE or GLOB pattern. Default: 50.', type: ['integer', 'null'], minimum: 1 },
            maxQueuedEvents: { description: 'Events waiting at the input gate of an object. Further events fail as overloaded. Default: 1000.', type: ['integer', 'null'], minimum: 1 },
            maxQueueTime: { description: 'Milliseconds after which an object whose oldest waiting event has waited longer rejects new events as overloaded. Default: 30000.', type: ['integer', 'null'], minimum: 1 }
          },
          additionalProperties: false
        }
      ]
    },
    apply: {
      description:
        'Who applies the renames and deletions of the classes declared in the exports, and their creations again: "command" is the durable-objects:apply command, run once per deployment before its rollout, "start" is the first Watt instance which starts with the configuration. Defaults to "command" with the coordinator placement, "start" otherwise.',
      type: 'string',
      enum: ['command', 'start']
    },
    catalogRefreshInterval: {
      description:
        'Milliseconds between two reads of the catalog of the namespaces, to learn about the classes deleted by newer deployments.',
      type: 'integer',
      minimum: 100,
      default: 10000
    },
    idleTimeout: {
      description: 'Milliseconds of inactivity after which an object is evicted from memory.',
      type: 'integer',
      minimum: 0,
      default: 70000
    },
    dormantTimeout: {
      description:
        'Milliseconds for which a thread keeps the lease of an object after it evicted it from memory, so that the call which wakes it on that thread skips the acquisition of the lease and the verification of the replica. The object stays on its thread for that long: a move or a drain releases it. 0 releases the lease at the eviction.',
      type: 'integer',
      minimum: 0,
      default: 60000
    },
    maxDormantObjects: {
      description:
        'The evicted objects each thread keeps the lease of. Past them, the lease of the one evicted first is released.',
      type: 'integer',
      minimum: 0,
      default: 10000
    },
    memory: {
      description:
        'The Durable Objects each thread keeps in memory. Past them the idle objects used least recently are evicted, as after "idleTimeout", and when every object is busy the activation of one more fails as overloaded.',
      type: 'object',
      properties: {
        maxObjects: {
          description: 'Objects in memory of each thread. Default: no cap.',
          type: ['integer', 'null'],
          minimum: 1
        },
        pressure: {
          description:
            'Fraction of the memory limit above which the Watt instance is under memory pressure: each thread then keeps a tenth fewer objects than it holds, and again while its memory keeps growing. null disables it.',
          type: ['number', 'null'],
          exclusiveMinimum: 0,
          maximum: 1,
          default: 0.8
        },
        limit: {
          description:
            'Memory limit of the Watt instance, in bytes, for the memory pressure. Default: the limit of the container, or the total memory of the machine where there is none, as in local development or on macOS: the resident set of the process is then compared with it. In a container the lower of this and its limit applies.',
          type: ['integer', 'null'],
          minimum: 1
        },
        step: {
          description: 'Fraction of the objects a thread holds by which its cap is lowered under memory pressure, and raised again later.',
          type: 'number',
          exclusiveMinimum: 0,
          exclusiveMaximum: 1,
          default: 0.1
        },
        margin: {
          description: 'Fraction of the memory limit the memory must grow by, above the level the cap was last lowered at, before the cap is lowered again.',
          type: 'number',
          exclusiveMinimum: 0,
          exclusiveMaximum: 1,
          default: 0.02
        },
        minObjects: {
          description: 'Objects a thread always keeps under memory pressure.',
          type: 'integer',
          minimum: 1,
          default: 1
        },
        calmChecks: {
          description: 'Reads of the memory in a row without a new high after which the cap set under memory pressure is raised by one step.',
          type: 'integer',
          minimum: 1,
          default: 30
        },
        peakChecks: {
          description: 'Reads of the memory the cap is raised or removed on: their highest value counts, over this many reads at least and twice as many at most.',
          type: 'integer',
          minimum: 1,
          default: 150
        },
        checkInterval: {
          description: 'Milliseconds between two reads of the memory.',
          type: 'integer',
          minimum: 100,
          default: 1000
        },
        saturation: {
          description:
            'The saturation each thread with a cap sends to Watt as a health signal. It tells how full the thread is: (objects in memory + objects evicted or refused for lack of room) / maximum objects in memory. 1 is full.',
          type: 'object',
          properties: {
            threshold: {
              description: 'Threshold sent with the signal: above it the application needs more Watt instances.',
              type: 'number',
              exclusiveMinimum: 0,
              default: 0.9
            },
            window: {
              description: 'Milliseconds an object evicted to make room, or refused, counts as left out.',
              type: 'integer',
              minimum: 1000,
              default: 60000
            },
            maxObjects: {
              description: 'Objects left out which are remembered at most by each thread.',
              type: 'integer',
              minimum: 1,
              default: 10000
            }
          },
          additionalProperties: false
        }
      },
      additionalProperties: false
    },
    secret: {
      description:
        'The secret used to derive and validate object IDs. When missing, IDs are derived from the application ID and can be forged.',
      type: 'string'
    }
  },
  additionalProperties: false
}

export const queues = {
  description: 'Queue producers and consumers. Merged with the "queues" property of the Wrangler configuration file.',
  type: 'object',
  properties: {
    producers: {
      description: 'Producer bindings, mapping the binding name to the name of the queue, or to an object with the name of the queue and its delivery delay.',
      type: 'object',
      additionalProperties: {
        anyOf: [
          { type: 'string' },
          {
            type: 'object',
            properties: {
              queue: { type: 'string' },
              deliveryDelay: {
                description: 'Seconds by which the delivery of the messages is delayed, unless they set delaySeconds.',
                type: 'number',
                minimum: 0,
                maximum: 43200
              }
            },
            required: ['queue'],
            additionalProperties: false
          }
        ]
      }
    },
    consumers: {
      description: 'The queues consumed by the queue handler of the Worker. Each queue is stored by the application consuming it.',
      type: 'array',
      items: {
        type: 'object',
        properties: {
          queue: { type: 'string' },
          maxBatchSize: { description: 'The maximum number of messages of a batch. Default: 10.', type: 'integer', minimum: 1, maximum: 100 },
          maxBatchTimeout: {
            description: 'The maximum number of seconds to wait for a batch to fill up. Default: 5.',
            type: 'number',
            minimum: 0,
            maximum: 60
          },
          maxRetries: { description: 'The maximum number of retries of a message. Default: 3.', type: 'integer', minimum: 0, maximum: 100 },
          retryDelay: { description: 'Seconds after which a message is retried, unless the retry sets delaySeconds. Default: 0.', type: 'number', minimum: 0, maximum: 43200 },
          maxConcurrency: { description: 'The maximum number of batches delivered at the same time. Default: 250.', type: 'integer', minimum: 1, maximum: 250 },
          deadLetterQueue: { description: 'The queue receiving the messages which exhausted their retries.', type: 'string' },
          paused: {
            description: 'Pauses the delivery of the messages, which the queue keeps accepting. Delivery resumes when the application starts without it.',
            type: 'boolean'
          }
        },
        required: ['queue'],
        additionalProperties: false
      }
    },
    applications: {
      description: 'Maps the name of a queue to the ID of the application consuming it, which stores it. Queues not listed are stored by this application.',
      type: 'object',
      additionalProperties: { type: 'string' }
    },
    messageRetentionPeriod: {
      description: 'Seconds after which the messages of the queues stored by this application are deleted, even if they were not delivered.',
      type: 'integer',
      minimum: 60,
      maximum: 1209600,
      default: 345600
    }
  },
  additionalProperties: false
}

export const kvNamespaces = {
  description:
    'KV namespace bindings, mapping the binding name to the ID of the namespace, or to an object with the ID. Merged with the "kv_namespaces" property of the Wrangler configuration file. Bindings with the same ID use the same data, in every application using the same store.',
  type: 'object',
  additionalProperties: {
    anyOf: [
      { type: 'string' },
      {
        type: 'object',
        properties: {
          id: {
            description: 'The ID of the namespace. Defaults to the "id" in the Wrangler configuration file, or to the binding name.',
            type: 'string'
          }
        },
        additionalProperties: false
      }
    ]
  }
}

export const kv = {
  description: 'The store of the KV namespaces.',
  type: 'object',
  properties: {
    store: {
      description:
        'The store of the namespaces of every Watt instance: a Postgres URL, i.e. "postgres://user:password@host/database", whose "schema" and "tablePrefix" query parameters set where the tables are created ("public" and "plt_kv" by default), or a Valkey URL, i.e. "redis://host:6379" or "rediss://…", whose "keyPrefix" query parameter sets the prefix of the keys ("plt:kv" by default). Valkey must not be a cluster, and should run with "maxmemory-policy noeviction" and "appendonly yes". When missing, the namespaces are stored in SQLite databases in "path", for a single Watt instance.',
      type: 'string'
    },
    path: {
      description: 'The folder of the SQLite databases, relative to the application root, when "store" is not set. Applications using the same folder share the namespaces.',
      type: 'string',
      default: '.lavoratore/kv'
    },
    blobs: {
      description:
        'An S3 URL, i.e. "s3://bucket/prefix", storing the values larger than "blobThreshold", with the "region", "endpoint" and "forcePathStyle" query parameters of the S3 replicas of Durable Objects. Requires a Postgres or Valkey store. When missing, every value is stored in the store.',
      type: 'string'
    },
    blobThreshold: {
      description: 'The size in bytes above which values are stored in "blobs". Defaults to 1 MiB with Postgres, and 64 KiB with Valkey.',
      type: 'integer',
      minimum: 0
    },
    cache: {
      description:
        'The cache of the entries read by each thread. Writes drop the keys from the caches of every thread. Enabled by default with Postgres and Valkey, disabled with SQLite.',
      anyOf: [
        { type: 'boolean' },
        {
          type: 'object',
          properties: {
            ttl: { description: 'Seconds an entry is cached for, unless the read sets "cacheTtl".', type: 'integer', minimum: 30, default: 60 },
            maxBytes: { description: 'The size of the cache of each thread, in bytes.', type: 'integer', minimum: 0, default: 67108864 }
          },
          additionalProperties: false
        }
      ]
    },
    sweepInterval: {
      description: 'Milliseconds between the deletions of the expired entries. 0 disables them: expired entries are still never returned.',
      type: 'integer',
      minimum: 0,
      default: 60000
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
    r2Buckets: {
      description:
        'R2 bucket bindings, mapping the binding name to the URL of an S3 or S3-compatible bucket, i.e. "s3://bucket/prefix", whose "region", "endpoint" and "forcePathStyle" query parameters configure S3-compatible stores. Credentials come from the standard AWS environment variables, files and roles. Overrides the bucket of the bindings in the "r2_buckets" property of the Wrangler configuration file, which otherwise use the S3 bucket named "bucket_name".',
      type: 'object',
      additionalProperties: { type: 'string' }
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
    rules: {
      description:
        'Module rules, in the Wrangler format: the globs of the files imported by the Worker as compiled WebAssembly modules ("CompiledWasm"), strings ("Text") or ArrayBuffers ("Data"). Overrides the "rules" property of the Wrangler configuration file.',
      type: 'array',
      items: {
        type: 'object',
        properties: {
          type: {
            type: 'string',
            enum: ['ESModule', 'CommonJS', 'CompiledWasm', 'Text', 'Data', 'PythonModule', 'PythonRequirement']
          },
          globs: { type: 'array', items: { type: 'string' }, minItems: 1 },
          fallthrough: { type: 'boolean' }
        },
        required: ['type', 'globs'],
        additionalProperties: false
      }
    },
    kvNamespaces,
    kv,
    durableObjects,
    queues
  },
  default: {},
  additionalProperties: false
}

const server = structuredClone(utilsSchemaComponents.server)
delete server.properties.http2

export const schemaComponents = { lavoratore, durableObjects, kvNamespaces, kv, queues }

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
