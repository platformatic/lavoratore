import { resolve } from 'node:path'
import { createApplicationKey, defaultSecret, namespaceKeyId } from './ids.js'

export const defaultStoragePath = '.lavoratore/durable-objects'

// Replays the migrations and returns the classes hosted by the application, plus the classes deleted by each tag
export function resolveMigrations (application, migrations = []) {
  const classes = new Map()
  const steps = []

  const create = (className, sql) => {
    if (classes.has(className)) {
      throw new Error(`The Durable Object class "${className}" is created more than once in the migrations.`)
    }

    classes.set(className, { className, originalName: className, keyId: namespaceKeyId(application, className), sql, aliases: [] })
  }

  for (const migration of migrations) {
    const deleted = []

    if (migration.transferred_classes?.length) {
      throw new Error('The "transferred_classes" migration directive is not supported.')
    }

    for (const className of migration.new_sqlite_classes ?? []) {
      create(className, true)
    }

    for (const className of migration.new_classes ?? []) {
      create(className, false)
    }

    for (const { from, to } of migration.renamed_classes ?? []) {
      const record = classes.get(from)

      if (!record) {
        throw new Error(`Cannot rename the Durable Object class "${from}" since no migration created it.`)
      }

      classes.delete(from)
      classes.set(to, { ...record, className: to, aliases: [...record.aliases, from] })
    }

    for (const className of migration.deleted_classes ?? []) {
      const record = classes.get(className)

      if (!record) {
        throw new Error(`Cannot delete the Durable Object class "${className}" since no migration created it.`)
      }

      classes.delete(className)
      deleted.push(record)
    }

    steps.push({ tag: migration.tag, deleted })
  }

  return { classes, steps }
}

// Merges the Wrangler configuration with the application configuration, which takes precedence
export function resolveDurableObjectsConfig ({ application, root, wrangler, options = {} }) {
  const bindings = {}

  for (const { name, class_name: className, script_name: scriptName } of wrangler.durable_objects?.bindings ?? []) {
    bindings[name] = { className, application: scriptName ?? application }
  }

  for (const [name, binding] of Object.entries(options.bindings ?? {})) {
    bindings[name] =
      typeof binding === 'string'
        ? { className: binding, application }
        : { className: binding.className, application: binding.application ?? application }
  }

  const migrations = options.migrations ?? wrangler.migrations ?? []
  const { classes, steps } = resolveMigrations(application, migrations)

  for (const [name, { className, application: target }] of Object.entries(bindings)) {
    if (target === application && !classes.has(className)) {
      throw new Error(
        `The Durable Object binding "${name}" references the class "${className}", which no migration created. Add it to "new_sqlite_classes" in the migrations.`
      )
    }
  }

  // Every name a class had is accepted, so that callers which are not yet aware of a rename keep working
  const aliases = new Map()

  for (const record of classes.values()) {
    aliases.set(record.className, record)

    for (const alias of record.aliases) {
      aliases.set(alias, record)
    }
  }

  const secret = options.secret
  const keys = new Map()

  return {
    application,
    bindings,
    classes,
    aliases,
    steps,
    storagePath: resolve(root, options.storage?.path ?? defaultStoragePath),
    idleTimeout: options.idleTimeout ?? 70000,
    leaseTtl: options.placement?.leaseTtl ?? 10000,
    // The key used to derive and validate the IDs of the namespaces hosted by an application
    getApplicationKey (target) {
      let key = keys.get(target)

      if (!key) {
        key = createApplicationKey(secret ?? defaultSecret(target), target)
        keys.set(target, key)
      }

      return key
    }
  }
}
