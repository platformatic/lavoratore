import { kMetadata } from '@platformatic/foundation'
// The arguments of the commands are parsed with node:util. wattpm gives the commands a parseArgs of its own in their
// context, with another signature, parseArgs(args, options): it is not used
import { parseArgs as parseCommandArgs } from 'node:util'
import { needsDurableObjects, resolveDurableObjectsConfig } from './durable/config.js'
import { idFromName, isValidId, objectKey as objectKeyOf } from './durable/ids.js'
import { Mover } from './durable/move.js'
import { rebuildAlarmIndex, rebuildOwnedIndex } from './durable/rebuild.js'
import { setTimeout as sleep } from 'node:timers/promises'
import { applyCatalog, catalogStatus, kFollowersSwitchLifetime, loadCatalog, membersWithoutFollowers, openFollowersSwitch } from './durable/status.js'
import { loadWranglerConfig } from './wrangler.js'

// Why a move was refused, see performMove()
const refusals = {
  unplaced: 'it was never activated, or the member it is on is not live',
  moved: 'it moved meanwhile',
  dead: to => `the member "${to}" is not live`,
  draining: to => `the member "${to}" is draining`,
  unpromoted: to => `the member "${to}" is not promoted`,
  unhosted: to => `the member "${to}" does not host its class`,
  restoring: to => `the member "${to}" restores too much already to restore it at once: try again, or move it with --no-prepare`
}

function describeRefusal (reason, to) {
  const refusal = refusals[reason]
  return typeof refusal === 'function' ? refusal(to) : (refusal ?? reason)
}

function describeMove ({ evicted, prepared }, to) {
  const activation = prepared ? `activated on "${to}"` : `not activated on "${to}" yet: its next event activates it`
  return evicted ? `stopped on its previous member and ${activation}` : `not active on its previous member, ${activation}`
}

// The namespace key of a class, by its current name or a previous one. The catalog decides, as for the running Watt
// instances: the records of the configuration are provisional, computed as if the catalog was empty, and differ from
// it for a class created again (a new generation) or renamed (the key of the original name). Without a catalog yet,
// the configuration is all there is.
async function findKeyId (config, className, logger) {
  const { document } = await loadCatalog(config, { logger })

  if (document) {
    // By the current names first: a previous name of a class can be the current name of another, created after the
    // rename, which is the one the applications reach by that name
    const live = document.namespaces.filter(namespace => namespace.state === 'live')
    const namespace = live.find(namespace => namespace.name === className) ?? live.find(namespace => namespace.aliases?.includes(className))
    return namespace?.keyId ?? null
  }

  return config.aliases.get(className)?.keyId ?? null
}

// Resolves the Durable Objects configuration of an application as its threads do, with what it was resolved from
async function loadApplication (application, configFile) {
  // Imported lazily, since index.js exports the commands
  const { loadConfiguration } = await import('../index.js')
  const config = await loadConfiguration(configFile)
  const root = config[kMetadata].root
  const options = config.lavoratore ?? {}
  const { path: wranglerPath, config: wrangler } = await loadWranglerConfig(root, options.configFile, options.environment)

  if (!needsDurableObjects(wrangler, options.durableObjects)) {
    return null
  }

  return { config: resolveDurableObjectsConfig({ application, root, wrangler, options: options.durableObjects }), root, options, wrangler, wranglerPath }
}

export async function loadDurableObjectsConfig (application, configFile) {
  return (await loadApplication(application, configFile))?.config ?? null
}

// wattpm <application>:durable-objects:apply [--readmit] [--approval <generation>]
async function apply (logger, configFile, args = [], { application, logFatalError }) {
  const loaded = await loadApplication(application.id, configFile)

  if (!loaded) {
    logFatalError(logger, `The application "${application.id}" has no Durable Objects.`)
    return
  }

  let values

  try {
    ;({ values } = parseCommandArgs({ args, options: { readmit: { type: 'boolean', default: false }, approval: { type: 'string' } }, strict: true }))
  } catch (err) {
    logFatalError(logger, err.message)
    return
  }

  let approval = null

  if (values.approval !== undefined) {
    approval = Number(values.approval)

    if (!Number.isInteger(approval) || approval < 1) {
      logFatalError(logger, 'The --approval option takes the generation of an approval of ICC, a positive integer.')
      return
    }
  }

  let plan

  try {
    plan = await applyCatalog(loaded.config, { ...loaded, logger, approval, readmit: values.readmit })
  } catch (err) {
    logFatalError(logger, `Cannot apply the Durable Object classes of the application "${application.id}": ${err.message}`)
    return
  }

  // The gate of a catalog ordered by the approvals of ICC, see planCatalog()
  if (plan.gate === 'superseded') {
    logFatalError(logger, `The approval ${approval} is superseded: the catalog of the application "${application.id}" applied the approval ${plan.document.approval} already.`)
    return
  }

  if (plan.gate === 'duplicate') {
    logger.info(`The approval ${approval} was applied to the Durable Object classes of the application "${application.id}" already: nothing changed.`)
    return
  }

  for (const change of plan.changes) {
    switch (change.type) {
      case 'renamed':
        logger.info(`Renamed the class "${change.from}" to "${change.to}".`)
        break
      case 'deleted':
        logger.warn(`Deleting the class "${change.className}" and its data: the Watt instances complete the deletion.`)
        break
      case 'created':
        logger.info(`Created the class "${change.className}" (generation ${change.generation}).`)
        break
      default:
        logger.info(`Updated the class "${change.className}".`)
    }
  }

  for (const { className, state } of plan.removable) {
    logger.info(`The ${state} entry of the class "${className}" is applied, and can be removed from the exports.`)
  }

  for (const warning of plan.warnings) {
    logger.warn(warning)
  }

  logger.info(`Applied the Durable Object classes of the application "${application.id}" (${plan.store}): ${plan.changes.length} changes. The deployment can roll out.`)
}

// wattpm <application>:durable-objects:rebuild-alarms
async function rebuildAlarms (logger, configFile, _args, { application, logFatalError }) {
  const config = await loadDurableObjectsConfig(application.id, configFile)

  if (!config) {
    logFatalError(logger, `The application "${application.id}" has no Durable Objects.`)
    return
  }

  const { objects, alarms, rebuilt } = await rebuildAlarmIndex(config, { logger })
  logger.info(`Scanned ${objects} Durable Objects of the application "${application.id}": ${alarms} with an alarm, ${rebuilt} index entries rebuilt.`)
}

// wattpm <application>:durable-objects:rebuild-index
async function rebuildIndex (logger, configFile, _args, { application, logFatalError }) {
  const config = await loadDurableObjectsConfig(application.id, configFile)

  if (!config) {
    logFatalError(logger, `The application "${application.id}" has no Durable Objects.`)
    return
  }

  if (config.placement.type !== 'coordinator') {
    logFatalError(logger, 'The index of the Durable Objects of each member exists with the "coordinator" placement only.')
    return
  }

  const { destinations, removed, supported, objects, repaired } = await rebuildOwnedIndex(config, { logger })
  logger.info(`Indexed the ${destinations} placed Durable Objects of the application "${application.id}" by member: ${removed} stale entries removed.`)

  if (objects !== undefined) {
    logger.info(`Added ${objects} Durable Objects to the index of the objects of each class, without a name until they are activated again: ${repaired} objects left in memory by members which died were written as idle.`)
  }

  if (!supported) {
    logger.warn(`A live member of the application "${application.id}" runs a version of Lavoratore which does not maintain the index: the objects it places are not indexed until the command runs again.`)
  }
}

// wattpm <application>:durable-objects:followers on|off|status|pending|abandon
async function followers (logger, configFile, args, { application, logFatalError }) {
  const config = await loadDurableObjectsConfig(application.id, configFile)
  const { values, positionals } = parseCommandArgs({ args, options: { store: { type: 'string' }, object: { type: 'string' } }, allowPositionals: true, strict: false })
  const action = positionals[0] ?? 'status'

  if (!config) {
    logFatalError(logger, `The application "${application.id}" has no Durable Objects.`)
    return
  }

  if (!['on', 'off', 'status', 'pending', 'abandon'].includes(action) || (action === 'abandon' && Boolean(values.store) === Boolean(values.object))) {
    logFatalError(logger, `Usage: ${application.id}:durable-objects:followers on|off|status|pending, or abandon (--store <store ID> | --object <object key>)`)
    return
  }

  if (!config.replication || config.placement.type !== 'coordinator') {
    logFatalError(logger, 'The writes of Durable Objects are confirmed on followers with a replica and the "coordinator" placement only.')
    return
  }

  const followersSwitch = await openFollowersSwitch(config)

  try {
    const { on, number, version } = await followersSwitch.load()

    if (action === 'status') {
      logger.info(`The confirmation of the writes of the Durable Objects of "${application.id}" on followers is ${on ? 'on' : 'off'} (switch ${number}).`)
      return
    }

    if (!followersSwitch.supported) {
      logFatalError(logger, 'The replica of this application does not keep the record of the followers yet: only a Postgres replica does.')
      return
    }

    // The objects whose last writes may be on a follower and not in the replica
    if (action === 'pending') {
      const pending = await followersSwitch.pending()

      for (const { prefix, followers: list } of pending) {
        logger.info(`${prefix}: followed by ${list.map(follower => `${follower.member} (store ${follower.store})`).join(', ')}`)
      }

      logger.info(pending.length === 0
        ? 'No Durable Object has writes on a follower: every confirmed write is in the replica.'
        : `${pending.length} Durable Objects may have writes which only their follower holds. They are uploaded by their owners, or recovered when the objects are activated.`)
      return
    }

    // A follower which is gone for good: its objects start from the replica, without what it held
    if (action === 'abandon') {
      const abandoned = await followersSwitch.abandon(values.store ? { store: values.store } : { prefix: values.object })

      for (const prefix of abandoned) {
        logger.warn(`${prefix}: the writes its follower held, if any, are given up.`)
      }

      logger.info(abandoned.length === 0
        ? 'No Durable Object names this follower: nothing was given up.'
        : `${abandoned.length} Durable Objects start from the replica from now on: the writes which were confirmed and not uploaded are lost.`)
      return
    }

    if ((action === 'on') === on) {
      logger.info(`The confirmation of the writes on followers is ${on ? 'on' : 'off'} already (switch ${number}).`)
      return
    }

    if (action === 'on') {
      // A member which does not know about followers would take an object over without the writes its follower holds
      const missing = await membersWithoutFollowers(config, { logger })

      if (missing.length > 0) {
        logFatalError(logger, `These members do not have "confirmation": "followers" in their storage configuration, or run a version of Lavoratore without it: ${missing.join(', ')}.`)
        return
      }
    }

    if (!(await followersSwitch.commit({ on: action === 'on', number: number + 1 }, version))) {
      logFatalError(logger, 'The switch of the followers was changed by another command meanwhile: nothing was written.')
      return
    }

    if (action === 'on') {
      logger.info(`The confirmation of the writes on followers is on (switch ${number + 1}): the members use it for the objects they activate from now on.`)
      return
    }

    // A member which did not read the switch yet may still save a file: no copy of the switch outlives this wait
    logger.info(`The confirmation of the writes on followers is off (switch ${number + 1}): waiting ${kFollowersSwitchLifetime / 1000} seconds, the time a member uses its copy of the switch for.`)
    await sleep(kFollowersSwitchLifetime + 1000)
    logger.info('No follower saves a write from now on: the writes wait for the replica. The writes the followers hold are uploaded by their owners, or recovered when their objects are activated.')
  } finally {
    await followersSwitch.close()
  }
}

// wattpm <application>:durable-objects:move
async function move (logger, configFile, args, { application, logFatalError }) {
  const config = await loadDurableObjectsConfig(application.id, configFile)

  if (!config) {
    logFatalError(logger, `The application "${application.id}" has no Durable Objects.`)
    return
  }

  let values

  try {
    ;({ values } = parseCommandArgs({
      args,
      options: {
        class: { type: 'string' },
        name: { type: 'string' },
        id: { type: 'string' },
        to: { type: 'string' },
        from: { type: 'string' },
        limit: { type: 'string' },
        prepare: { type: 'boolean', default: true }
      },
      allowNegative: true,
      strict: true
    }))
  } catch (err) {
    logFatalError(logger, err.message)
    return
  }

  const usage = `Usage: ${application.id}:durable-objects:move --class <name> (--name <object name> | --id <id>) --to <memberId>, or --from <memberId> [--to <memberId>] [--limit <n>]`
  const single = values.class !== undefined || values.name !== undefined || values.id !== undefined

  if (single === (values.from !== undefined) || (single && (values.class === undefined || (values.name === undefined) === (values.id === undefined) || values.to === undefined))) {
    logFatalError(logger, usage)
    return
  }

  const limit = values.limit === undefined ? Infinity : Number(values.limit)

  if (!(Number.isInteger(limit) && limit > 0) && limit !== Infinity) {
    logFatalError(logger, 'The limit must be a positive integer.')
    return
  }

  if (config.placement.type !== 'coordinator') {
    logFatalError(logger, 'Durable Objects can only be moved between Watt instances with the "coordinator" placement.')
    return
  }

  if (!config.replication || config.placement.orphanPolicy !== 'restore') {
    logFatalError(logger, 'Moving a Durable Object requires the "storage.replica" option and the "restore" orphan policy: without them, the new Watt instance would start the object with empty storage.')
    return
  }

  const { prepare } = values
  const mover = new Mover(config, { logger })

  try {
    if (values.from !== undefined && limit === Infinity) {
      const { from, to = null } = values
      const result = await mover.drain(from, { to, prepare })
      const where = to ? ` to "${to}"` : ''

      switch (result.status) {
        case 'drained':
          logger.info(`Drained the member "${from}" of the application "${application.id}"${where}: ${result.moved} Durable Objects moved, ${result.rebound} rebound, and it receives no new ones.`)
          break
        case 'blocked': {
          // The members which restore too much already, see docs/design/restore-limit.md
          const restoring = result.restoring > 0 ? ` (${result.restoring} because the other members restore too much already: run the command again, or with --no-prepare)` : ''
          logFatalError(logger, `The member "${from}" of the application "${application.id}" is draining, but ${result.remaining} Durable Objects of the classes ${result.namespaces.join(', ')} have no other member to go to${where}${restoring}: ${result.moved} moved, ${result.rebound} rebound.`)
          break
        }
        default:
          logFatalError(logger, `The member "${from}" of the application "${application.id}" is draining, but ${result.remaining} Durable Objects are left on it: ${result.moved} moved, ${result.rebound} rebound, ${result.failed} failed, ${result.blocked} without a member to go to${where}. Run the command again.`)
      }

      return
    }

    if (values.from !== undefined) {
      const { from, to = null } = values
      const objectKeys = await mover.placedOn(from, limit)
      let moved = 0
      let refused = 0

      for (const objectKey of objectKeys) {
        const target = to ?? (await mover.pickTarget(objectKey, from))?.memberId

        if (!target) {
          logger.warn(`The Durable Object ${objectKey} was not moved: no other live member hosts its class.`)
          refused++
          continue
        }

        // The object is moved from the member it was found on: moved meanwhile by someone else, it is left alone
        const result = await mover.moveObject(objectKey, target, { prepare, from })

        if (result.outcome === 'moved') {
          logger.info(`Moved the Durable Object ${objectKey} from "${from}" to "${target}": ${describeMove(result, target)}.`)
          moved++
        } else if (result.outcome === 'refused') {
          logger.warn(`The Durable Object ${objectKey} was not moved to "${target}": ${describeRefusal(result.reason, target)}.`)
          refused++
        }
      }

      logger.info(`Moved ${moved} of the ${objectKeys.length} Durable Objects of the application "${application.id}" placed on the member "${from}" (up to ${limit}): ${refused} not moved.`)

      if (refused > 0) {
        logFatalError(logger, `${refused} Durable Objects were not moved.`)
      }

      return
    }

    const key = config.getApplicationKey(application.id)
    const keyId = await findKeyId(config, values.class, logger)

    if (!keyId) {
      logFatalError(logger, `The application "${application.id}" has no Durable Object class named "${values.class}".`)
      return
    }

    if (values.id !== undefined && !isValidId(key, values.id)) {
      logFatalError(logger, `The ID "${values.id}" is not a valid Durable Object ID of the application "${application.id}".`)
      return
    }

    const id = values.id ?? idFromName(key, values.name)
    const objectKey = objectKeyOf(application.id, keyId, id)
    const label = `"${values.class}" ${values.name !== undefined ? `named "${values.name}"` : `with ID ${id}`} (${objectKey})`
    const result = await mover.moveObject(objectKey, values.to, { prepare })

    switch (result.outcome) {
      case 'moved':
        logger.info(`Moved the Durable Object ${label} from "${result.from}" to "${result.to}": ${describeMove(result, result.to)}.`)
        break
      case 'unchanged':
        logger.info(`The Durable Object ${label} is on the member "${result.member}" already.`)
        break
      default:
        logFatalError(logger, `The Durable Object ${label} was not moved to "${values.to}": ${describeRefusal(result.reason, values.to)}.`)
    }
  } finally {
    await mover.close()
  }
}

function formatBytes (bytes) {
  if (bytes === null) {
    return 'size not known'
  }

  if (bytes < 1024) {
    return `${bytes} B`
  }

  return bytes < 1024 * 1024 ? `${(bytes / 1024).toFixed(1)} KB` : `${(bytes / 1024 / 1024).toFixed(1)} MB`
}

function formatTime (time) {
  return time === null ? 'not known' : new Date(time).toISOString()
}

function parseCount (value, fallback) {
  if (value === undefined) {
    return fallback
  }

  const count = Number(value)
  return Number.isInteger(count) && count >= 0 ? count : null
}

// wattpm <application>:durable-objects:objects
async function objects (logger, configFile, args, { application, logFatalError }) {
  const config = await loadDurableObjectsConfig(application.id, configFile)

  if (!config) {
    logFatalError(logger, `The application "${application.id}" has no Durable Objects.`)
    return
  }

  let values

  try {
    ;({ values } = parseCommandArgs({
      args,
      options: {
        class: { type: 'string' },
        prefix: { type: 'string' },
        name: { type: 'string' },
        id: { type: 'string' },
        'in-memory': { type: 'boolean', default: false },
        member: { type: 'string' },
        offset: { type: 'string' },
        limit: { type: 'string' }
      },
      strict: true
    }))
  } catch (err) {
    logFatalError(logger, err.message)
    return
  }

  const offset = parseCount(values.offset, 0)
  const limit = parseCount(values.limit, 20)

  if (values.class === undefined || [values.prefix, values.name, values.id].filter(value => value !== undefined).length > 1 || offset === null || !limit) {
    logFatalError(logger, `Usage: ${application.id}:durable-objects:objects --class <name> [--prefix <start of the name> | --name <object name> | --id <id>] [--in-memory] [--member <memberId>] [--offset <n>] [--limit <n>]`)
    return
  }

  if (config.placement.type !== 'coordinator') {
    logFatalError(logger, 'The Durable Objects are indexed with the "coordinator" placement only.')
    return
  }

  if (!config.placement.objectsIndex) {
    logFatalError(logger, 'The index of the Durable Objects is turned off ("placement.objectsIndex").')
    return
  }

  const key = config.getApplicationKey(application.id)
  const keyId = await findKeyId(config, values.class, logger)

  if (!keyId) {
    logFatalError(logger, `The application "${application.id}" has no Durable Object class named "${values.class}".`)
    return
  }

  if (values.id !== undefined && !isValidId(key, values.id)) {
    logFatalError(logger, `The ID "${values.id}" is not a valid Durable Object ID of the application "${application.id}".`)
    return
  }

  const id = values.id ?? (values.name !== undefined ? idFromName(key, values.name) : null)
  const mover = new Mover(config, { logger })
  let page

  try {
    page = await mover.listObjects({ keyId, prefix: values.prefix ?? null, id, inMemory: values['in-memory'], memberId: values.member ?? null, offset, limit })
  } finally {
    await mover.close()
  }

  const what = values.member !== undefined ? `placed on "${values.member}"` : values['in-memory'] ? 'in memory' : 'which match'
  logger.info(`Durable Objects of the class "${values.class}" of the application "${application.id}": ${page.total} ${what}, ${page.inMemory} of the class in memory. Showing ${page.objects.length} from ${offset}.`)

  for (const object of page.objects) {
    const label = object.name === null ? object.id : `"${object.name}" (${object.id})`
    const where = object.memberId === null ? 'not placed' : `on "${object.memberId}"`
    const sockets = object.webSockets > 0 ? `, ${object.webSockets} WebSockets` : ''
    const evicted = object.state === 'idle' && object.evictedAt !== null ? `, evicted ${formatTime(object.evictedAt)}` : ''
    logger.info(`  ${label}: ${object.state} ${where}, ${formatBytes(object.storageBytes)}${sockets}, activated ${formatTime(object.activatedAt)}${evicted}`)
  }

  if (page.truncated) {
    logger.warn(values.member !== undefined ? 'The member has more objects than those read: the list is not complete.' : 'More objects have the prefix than those read to find the ones in memory: the list is not complete. Use a longer prefix.')
  }

  if (!page.complete) {
    logger.warn(`A live member of the application "${application.id}" does not write the index of the objects: the objects it activates are missing or late in the list.`)
  }
}

function describeCheck (label, result) {
  return result.ok ? `${label} (${result.ms} ms)` : null
}

// wattpm <application>:durable-objects:diagnose
async function diagnose (logger, configFile, _args, { application, logFatalError }) {
  const config = await loadDurableObjectsConfig(application.id, configFile)

  if (!config) {
    logFatalError(logger, `The application "${application.id}" has no Durable Objects.`)
    return
  }

  if (config.placement.type !== 'coordinator') {
    logFatalError(logger, 'There is one Watt instance, and nothing to reach, without the "coordinator" placement.')
    return
  }

  const mover = new Mover(config, { logger })
  let failures = 0

  try {
    let members

    try {
      const ms = await mover.pingValkey()
      logger.info(`Valkey answers from here in ${Math.round(ms * 100) / 100} ms.`)
      members = await mover.membersStatus()
    } catch (err) {
      logFatalError(logger, `Cannot reach Valkey from here: ${err.message}`)
      return
    }

    if (config.replication) {
      try {
        const start = Date.now()
        await loadCatalog(config, { logger })
        logger.info(`The replica answers from here in ${Date.now() - start} ms.`)
      } catch (err) {
        failures++
        logger.error(`Cannot reach the replica from here: ${err.message}`)
      }
    } else {
      logger.info('The application has no replica.')
    }

    if (members.length === 0) {
      logFatalError(logger, `The application "${application.id}" has no live member.`)
      return
    }

    logger.info(`Live members of the application "${application.id}":`)
    let open = 0

    for (const member of members) {
      const { memberId, address, placed, inMemory, utilization, room, giving, saturation, draining, promoted } = member
      const saturated = giving > 0 || room === 0 || (saturation !== null && saturation >= config.memory.saturation.threshold)
      const busy = utilization !== null && utilization >= (config.placement.rebalance?.busyUtilization ?? 0.8)
      const flags = [draining ? 'draining' : null, promoted ? null : 'not promoted', saturated ? `saturated${giving > 0 ? `, ${giving} objects to give away` : ''}` : null, busy ? 'busy' : null].filter(Boolean)
      const usage = utilization === null ? 'utilization not known' : `utilization ${Math.round(utilization * 100)}%`
      const space = room === null ? '' : `, room for ${room} more in memory`
      logger.info(`  ${memberId}: ${address}, ${placed} Durable Objects placed, ${inMemory} in memory${space}, ${usage}${flags.length > 0 ? `, ${flags.join(', ')}` : ''}`)

      if (!draining && promoted && !saturated && !busy) {
        open++
      }

      let report

      try {
        report = await mover.diagnoseMember(member)
      } catch (err) {
        failures++
        logger.error(`    cannot be reached from here: ${err.message}`)
        continue
      }

      if (report === null) {
        logger.warn('    runs a version of Lavoratore which cannot tell what it reaches')
        continue
      }

      // A member which could not list the others reached none of them, as far as anybody knows
      if (!Array.isArray(report.members)) {
        failures++
        logger.error(`    cannot list the other members to reach them: ${report.membersError ?? 'no answer'}`)
      }

      const checks = [['Valkey', report.valkey], ...(report.replica ? [['the replica', report.replica]] : []), ...(report.members ?? []).map(peer => [`"${peer.memberId}"`, peer])]
      const reached = checks.map(([label, result]) => describeCheck(label, result)).filter(Boolean)

      if (reached.length > 0) {
        logger.info(`    reaches ${reached.join(', ')}`)
      }

      for (const [label, result] of checks) {
        if (!result.ok) {
          failures++
          logger.error(`    cannot reach ${label}: ${result.error}`)
        }
      }
    }

    // The members which take new objects have no room, or no time, for them
    if (open === 0) {
      logger.warn(`No member of the application "${application.id}" can take more Durable Objects: each is draining, not promoted, saturated or busy. The application needs more Watt instances.`)
    }
  } finally {
    await mover.close()
  }

  if (failures > 0) {
    logFatalError(logger, `${failures} checks failed.`)
  } else {
    logger.info('Every member reaches Valkey, the replica and the other members.')
  }
}

// The live members of the application, with the objects placed on each (wattpm <application>:durable-objects:status)
async function logMembers (logger, config, application) {
  const mover = new Mover(config, { logger })
  let members
  let indexed

  try {
    members = await mover.members()
    indexed = await mover.indexReady()
  } catch (err) {
    logger.warn(`Cannot list the members of the application "${application}": ${err.message}`)
    return
  } finally {
    await mover.close()
  }

  if (members.length === 0) {
    logger.info(`The application "${application}" has no live member.`)
    return
  }

  logger.info(`Live members of the application "${application}":`)

  for (const { memberId, address, load, objects, draining } of members.sort((a, b) => a.memberId.localeCompare(b.memberId))) {
    logger.info(`  ${memberId}: ${address}, load ${load}, ${objects} Durable Objects${draining ? ', draining' : ''}`)
  }

  if (!indexed) {
    logger.info(`The index of the Durable Objects of each member is not built yet: the objects are counted by scanning the placements. The members build it once they all run a version of Lavoratore which maintains it, or "wattpm ${application}:durable-objects:rebuild-index" builds it.`)
  }
}

// wattpm <application>:durable-objects:status
async function status (logger, configFile, _args, { application, logFatalError }) {
  const config = await loadDurableObjectsConfig(application.id, configFile)

  if (!config) {
    logFatalError(logger, `The application "${application.id}" has no Durable Objects.`)
    return
  }

  const result = await catalogStatus(config, { logger })

  if (result.document) {
    const ordering = result.ordering === 'icc' ? `ordered by the approvals of ICC, last approval ${result.approval}` : 'ordered by the apply command'
    logger.info(`Durable Objects catalog of the application "${application.id}" (${result.store}), revision ${result.revision}, ${ordering}:`)
  } else {
    // With the command, the instances of the exports create nothing: the first command creates the catalog
    const creator = config.declaration.kind === 'exports' && config.apply === 'command'
      ? `the first "wattpm ${application.id}:durable-objects:apply"`
      : 'the first start of the application'
    logger.info(`The application "${application.id}" has no Durable Objects catalog yet (${result.store}): it is created by ${creator}.`)
  }

  for (const { name, aliases, generation, state, storage } of result.namespaces) {
    const previous = aliases.length > 0 ? `, previously ${aliases.join(', ')}` : ''
    logger.info(`  ${name}: ${state}, generation ${generation}, ${storage}${previous}`)
  }

  for (const name of result.pending) {
    logger.warn(`The deletion of the class "${name}" is pending: the next start of the application retries its cleanup.`)
  }

  for (const { className, state } of result.removable) {
    logger.info(`The ${state} entry of the class "${className}" is applied, and can be removed from the exports.`)
  }

  for (const change of result.changes) {
    logger.info(`Applying this configuration would change: ${JSON.stringify(change)}`)
  }

  if (result.error) {
    logger.error(`This configuration is invalid against the catalog: ${result.error}`)
  }

  if (config.placement.type === 'coordinator') {
    await logMembers(logger, config, application.id)
  }
}

// The commands of the application, run by wattpm (see loadApplicationsCommands in @platformatic/runtime)
export function createCommands (id) {
  const command = `${id}:durable-objects:rebuild-alarms`
  const statusCommand = `${id}:durable-objects:status`
  const applyCommand = `${id}:durable-objects:apply`
  const moveCommand = `${id}:durable-objects:move`
  const indexCommand = `${id}:durable-objects:rebuild-index`
  const objectsCommand = `${id}:durable-objects:objects`
  const diagnoseCommand = `${id}:durable-objects:diagnose`
  const followersCommand = `${id}:durable-objects:followers`

  return {
    commands: { [followersCommand]: followers, [command]: rebuildAlarms, [statusCommand]: status, [applyCommand]: apply, [moveCommand]: move, [indexCommand]: rebuildIndex, [objectsCommand]: objects, [diagnoseCommand]: diagnose },
    help: {
      [followersCommand]: {
        usage: `${followersCommand} on|off|status|pending, or ${followersCommand} abandon (--store <store ID> | --object <object key>)`,
        description: 'Turn on or off the confirmation of the writes of the Durable Objects on followers, with the coordinator placement and a replica',
        footer: `
With the switch on, a member whose storage has "confirmation": "followers"
confirms a write once another member saved it, or once it is uploaded to the
replica, whichever comes first, and uploads it in the background. A member which
takes an object over first recovers what the follower of its previous owner
holds. "on" is refused while a live member cannot do that. "off" takes effect
on every member within ten seconds, which the command waits for: from then on
the writes wait for the replica, as without followers.

"pending" lists the objects whose last writes may be on a follower and not in
the replica yet, with the member and the store which hold them. An object whose
owner died does not start until its follower answered. When the follower is
gone for good, i.e. its disk is lost, "abandon" gives up what it held, for
every object which names its store or for one object: they start from the
replica, and the writes which were confirmed and not uploaded are lost.
`
      },
      [objectsCommand]: {
        usage: `${objectsCommand} --class <name> [--prefix <start of the name> | --name <object name> | --id <id>] [--in-memory] [--member <memberId>] [--offset <n>] [--limit <n>]`,
        description: 'List the Durable Objects of a class, with the Watt instance each is placed on, with the coordinator placement',
        footer: `
Lists the objects of a class from their index in Valkey, by name: all of them,
those whose name starts with --prefix, or the one with the given name or ID.
With --in-memory, the objects in memory, the newest activation first. With
--member, the objects placed on that member, in memory or not, by ID. Each
object is shown with its state, the member it is placed on, the size of its
database, its open WebSockets, and when it was activated and evicted. No Watt
instance is asked for its objects. --limit is 100 at most.
`
      },
      [diagnoseCommand]: {
        usage: diagnoseCommand,
        description: 'Check that Valkey, the replica and every Watt instance are reachable, with the coordinator placement',
        footer: `
Reaches Valkey and the replica from where the command runs, then asks every
live member what it reaches: Valkey, the replica and each of the other members.
It lists the members with the objects placed on each, those in memory, their
room and their event loop utilization, and tells when none of them can take
more objects. The command exits with an error when a check fails.
`
      },
      [indexCommand]: {
        usage: indexCommand,
        description: 'Build the index of the Durable Objects placed on each Watt instance, with the coordinator placement',
        footer: `
It also adds the objects placed before the index of the objects of each class
existed to that index, without a name until they are activated again.

The index lists the objects placed on each member, so that drains and the status
find them without scanning every placement. The members maintain it with every
placement and build it themselves once they all run a version of Lavoratore
which maintains it. Run the command to build it before then, or after the index
was lost. It can run while the application runs.
`
      },
      [moveCommand]: {
        usage: `${moveCommand} --class <name> (--name <object name> | --id <id>) --to <memberId>, or ${moveCommand} --from <memberId> [--to <memberId>] [--limit <n>]`,
        description: 'Move Durable Objects to another Watt instance, with the coordinator placement and a replica',
        footer: `
The first form moves one object, given by its class and its name or ID, to the
member with the given ID, which must be live, host the class and not be draining.
The second moves the objects placed on a member, to the given member or to
members chosen by the strategy of the placement. Without --limit, it drains the
member: the member is marked as draining, so that it receives no new objects
until it restarts, and emptied; the command exits with an error unless every
object was moved. With --limit, up to that many objects are moved, and the
member keeps receiving new ones. The objects keep their data and pending
events: the previous member stops them once their events in flight complete,
and the new one activates them, unless --no-prepare is given, in which case
their next event activates them.
`
      },
      [applyCommand]: {
        usage: applyCommand,
        description: 'Apply the renames and deletions of the Durable Object classes, before rolling out a deployment',
        footer: `
Run it once per deployment, with the configuration of the new deployment, before
its rollout: it applies the renames, deletions and creations again declared in
the exports, and records the deployment, so that the Watt instances of older
deployments never undo them. It checks first that the Worker exports the live
classes and not the deleted ones, and that no other application binds to the
deleted classes. Deployments can then roll out in any order.
`
      },
      [statusCommand]: {
        usage: statusCommand,
        description: 'Show the catalog of the Durable Object namespaces, and what the configuration would change',
        footer: `
Lists the classes the application ever had, with their state and generation, the
deletions whose cleanup is pending, the entries of the exports which are applied
and can be removed, and the changes the configuration would apply if deployed.
With the coordinator placement, it lists the live members too, with their load
and the number of objects placed on each.
`
      },
      [command]: {
        usage: command,
        description: 'Rebuild the alarm index of the Durable Objects from the objects stored in this Watt instance',
        footer: `
Run it on every Watt instance after the alarm index (the registry.db file of the
storage folder, or Valkey with the coordinator placement) was lost. It only adds
the entries which are missing, so it can run while the application runs.
`
      }
    }
  }
}
