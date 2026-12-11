const noop = () => {}

export const noopMetrics = {
  syncQueued: noop,
  restored: noop,
  pageMissed: noop,
  filled: noop,
  budget: noop,
  snapshotDeferred: noop,
  releases: noop,
  uploaded: noop,
  activationStep: noop,
  confirmed: noop,
  appended: noop,
  appendsPending: noop
}

const seconds = start => Number(process.hrtime.bigint() - start) / 1e9

// Metrics of the replication thread, registered in the Prometheus registry of the application, as Lavoratore does
export function createMetrics (prometheus) {
  if (!prometheus) {
    return noopMetrics
  }

  const { client, registry } = prometheus

  // Metrics are registered once per thread, even if the application is restarted in the same thread
  const metric = (Type, options) => registry.getSingleMetric(options.name) ?? new Type({ ...options, registers: [registry] })

  const queue = metric(client.Histogram, {
    name: 'lavoratore_do_replication_queue_seconds',
    help: 'Time a sync of a Durable Object waits in the replication thread before it starts.'
  })

  const restores = metric(client.Histogram, {
    name: 'lavoratore_do_restore_seconds',
    help: 'Time to restore the database of a Durable Object until it can be opened: fully, or page by page (paged).',
    labelNames: ['mode'],
    buckets: [0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300]
  })

  const misses = metric(client.Histogram, {
    name: 'lavoratore_do_page_miss_seconds',
    help: 'Time a query of a Durable Object restored page by page waited for a page not restored yet.',
    buckets: [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10]
  })

  const fills = metric(client.Histogram, {
    name: 'lavoratore_do_paged_fill_seconds',
    help: 'Time to restore every page of the database of a Durable Object restored page by page.',
    buckets: [0.1, 0.5, 1, 5, 10, 30, 60, 120, 300, 600, 1800, 3600]
  })

  const deferred = metric(client.Counter, {
    name: 'lavoratore_do_release_snapshots_deferred_total',
    help: 'Databases of Durable Objects closed at their release without their last snapshot, as too many waited open for theirs.'
  })

  const batches = metric(client.Histogram, {
    name: 'lavoratore_do_replication_batch_files',
    help: 'Files of the syncs of the Durable Objects uploaded to the replica in one transaction: one when few uploads run, more when they wait.',
    buckets: [1, 2, 4, 8, 16, 32, 64]
  })

  const steps = metric(client.Histogram, {
    name: 'lavoratore_do_replica_activation_step_seconds',
    help: 'Time each step of the activation of the replica of a Durable Object waited: claim and register (its generation), deleted (the check of its namespace), position, recover (what a follower held), snapshot, restore. Steps which run together overlap.',
    labelNames: ['step'],
    buckets: [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5]
  })

  const confirmations = metric(client.Counter, {
    name: 'lavoratore_do_writes_confirmed_total',
    help: 'Syncs of Durable Objects whose owner may use a follower, by what confirmed them: follower (it saved the file first), replica (the upload ended first, or the file did not go to the follower).',
    labelNames: ['by']
  })

  const pendingAppends = metric(client.Gauge, {
    name: 'lavoratore_do_follower_appends_pending',
    help: 'Files of Durable Objects which a follower was asked to save and did not answer for yet. At zero, lavoratore_do_follower_append_seconds has every file asked so far.'
  })

  const appends = metric(client.Histogram, {
    name: 'lavoratore_do_follower_append_seconds',
    help: 'Time a follower took to acknowledge a file of a Durable Object, from when its write asked, for every file it saved: also when the replica had confirmed the write first.',
    buckets: [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5]
  })

  // start is a process.hrtime.bigint() value
  return {
    activationStep (step, milliseconds) {
      steps.observe({ step }, milliseconds / 1000)
    },
    confirmed (by) {
      confirmations.inc({ by })
    },
    appended (milliseconds) {
      appends.observe(milliseconds / 1000)
    },
    appendsPending (change) {
      pendingAppends.inc(change)
    },
    uploaded (files) {
      batches.observe(files)
    },
    syncQueued (start) {
      queue.observe(seconds(start))
    },
    restored (paged, start) {
      restores.observe({ mode: paged ? 'paged' : 'full' }, seconds(start))
    },
    pageMissed (milliseconds) {
      misses.observe(milliseconds / 1000)
    },
    filled (start) {
      fills.observe(seconds(start))
    },
    snapshotDeferred () {
      deferred.inc()
    },
    // stats gives the databases being released, see Replicator.releases()
    releases (stats) {
      const releasing = metric(client.Gauge, {
        name: 'lavoratore_do_releasing_databases',
        help: 'Databases of Durable Objects being released on the Watt instance, by state: syncing (their last changes are being uploaded), awaiting_snapshot (open until their last snapshot is taken).',
        labelNames: ['state'],
        collect () {
          const { syncing, awaitingSnapshot } = this.stats()
          this.set({ state: 'syncing' }, syncing)
          this.set({ state: 'awaiting_snapshot' }, awaitingSnapshot)
        }
      })

      // Set here, not when the gauge is created: an application restarted in the same thread reads its new replicator
      releasing.stats = stats
    },
    // stats gives the bytes counted by the budget of the restores, see RestoreBudget.stats()
    budget (stats) {
      const bytes = metric(client.Gauge, {
        name: 'lavoratore_do_restore_bytes',
        help: 'Bytes of the databases of Durable Objects being restored on the Watt instance, by kind: reserved for a move, restoring for a move, restoring on demand.',
        labelNames: ['kind']
      })

      // Set here, not when the gauge is created: an application restarted in the same thread reads its new budget
      bytes.collect = function () {
        const { reserved, move, demand } = stats()
        this.set({ kind: 'reserved' }, reserved)
        this.set({ kind: 'move' }, move)
        this.set({ kind: 'demand' }, demand)
      }
    }
  }
}
