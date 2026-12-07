const noop = () => {}

export const noopMetrics = {
  activated: noop,
  evicted: noop,
  called: noop,
  routed: noop,
  leaseWait: noop,
  activationStep: noop,
  alarmLag: noop,
  replicated: noop,
  restored: noop,
  eventCpu: noop,
  overloaded: noop,
  moved: noop,
  setInstancesProvider: noop,
  setHibernatedProvider: noop,
  setMemoryProvider: noop
}

export function createMetrics (prometheus) {
  if (!prometheus) {
    return noopMetrics
  }

  const { client, registry } = prometheus
  let getInstances = () => []
  let getHibernated = () => []
  let getMemory = () => ({ ratio: null, cap: null })

  // Metrics are registered once per thread, even if the application is restarted in the same thread
  const metric = (Type, options) => registry.getSingleMetric(options.name) ?? new Type({ ...options, registers: [registry] })

  metric(client.Gauge, {
    name: 'lavoratore_do_active_instances',
    help: 'Number of active Durable Object instances.',
    labelNames: ['namespace'],
    collect () {
      this.reset()

      for (const instance of getInstances()) {
        this.inc({ namespace: instance.record.className })
      }
    }
  })

  metric(client.Gauge, {
    name: 'lavoratore_do_memory_utilization',
    help: 'Memory the Watt instance uses and does not give back, as a fraction of its memory limit, as last read by this thread: without what the kernel keeps for it, which counts for raising the cap on the objects. Missing without a limit.',
    collect () {
      const { ratio } = getMemory()

      // A gauge without labels is reset to 0, which is a value: the sample is removed when there is none
      if (ratio === null) {
        this.remove()
      } else {
        this.set(ratio)
      }
    }
  })

  metric(client.Gauge, {
    name: 'lavoratore_do_saturation',
    help: 'How full this thread is, as a ratio: (objects in memory + objects evicted or refused for lack of room in the last minute) / maximum objects in memory. 1 is full. Above 1, objects in use are being evicted or refused.',
    collect () {
      const { cap, saturation } = getMemory()

      if (cap === null || saturation === undefined) {
        this.remove()
      } else {
        this.set(saturation)
      }
    }
  })

  metric(client.Gauge, {
    name: 'lavoratore_do_objects_cap',
    help: 'Durable Objects this thread may keep in memory: the number configured, or the lower one set under memory pressure. Missing when nothing bounds them.',
    collect () {
      const { cap } = getMemory()

      if (cap === null) {
        this.remove()
      } else {
        this.set(cap)
      }
    }
  })

  metric(client.Gauge, {
    name: 'lavoratore_do_hibernated_instances',
    help: 'Number of Durable Objects evicted while their hibernatable WebSockets are open.',
    labelNames: ['namespace'],
    collect () {
      this.reset()

      for (const record of getHibernated()) {
        if (!record.dormant) {
          this.inc({ namespace: record.className })
        }
      }
    }
  })

  metric(client.Gauge, {
    name: 'lavoratore_do_dormant_instances',
    help: 'Number of Durable Objects evicted without such WebSockets whose lease their thread keeps, see dormantTimeout.',
    labelNames: ['namespace'],
    collect () {
      this.reset()

      for (const record of getHibernated()) {
        if (record.dormant) {
          this.inc({ namespace: record.className })
        }
      }
    }
  })

  metric(client.Gauge, {
    name: 'lavoratore_do_storage_bytes',
    help: 'Size of the databases of the active Durable Object instances.',
    labelNames: ['namespace'],
    collect () {
      this.reset()

      for (const instance of getInstances()) {
        this.inc({ namespace: instance.record.className }, instance.databaseSize)
      }
    }
  })

  metric(client.Gauge, {
    name: 'lavoratore_do_cpu_load',
    help: 'CPU time of the events of the active Durable Object instances per unit of time, in cores, averaged over a minute.',
    labelNames: ['namespace'],
    collect () {
      this.reset()

      for (const instance of getInstances()) {
        this.inc({ namespace: instance.record.className }, instance.sampleLoad())
      }
    }
  })

  const activations = metric(client.Counter, {
    name: 'lavoratore_do_activations_total',
    help: 'Number of Durable Object activations.',
    labelNames: ['namespace']
  })

  const evictions = metric(client.Counter, {
    name: 'lavoratore_do_evictions_total',
    help: 'Number of Durable Object evictions.',
    labelNames: ['namespace', 'reason']
  })

  const calls = metric(client.Counter, {
    name: 'lavoratore_do_calls_total',
    help: 'Number of calls to Durable Objects.',
    labelNames: ['namespace', 'result']
  })

  const callDuration = metric(client.Histogram, {
    name: 'lavoratore_do_call_duration_seconds',
    help: 'Duration of the calls to Durable Objects.',
    labelNames: ['namespace']
  })

  const routing = metric(client.Counter, {
    name: 'lavoratore_do_routing_total',
    help: 'Outcome of the routing of calls to Durable Objects.',
    labelNames: ['result']
  })

  const leaseWait = metric(client.Histogram, {
    name: 'lavoratore_do_lease_acquire_wait_seconds',
    help: 'Time spent waiting to acquire the lease of a Durable Object.'
  })

  const activationSteps = metric(client.Histogram, {
    name: 'lavoratore_do_activation_step_seconds',
    help: 'Time each step of the activation of a Durable Object took: placement (the owner is verified), waiting (for the last instance of the object), lease, replica, storage (the database is opened), alarm (its index is checked).',
    labelNames: ['step'],
    buckets: [0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5]
  })

  const alarmLag = metric(client.Histogram, {
    name: 'lavoratore_do_alarm_lag_seconds',
    help: 'Delay between the scheduled time of Durable Object alarms and their execution.'
  })

  const replication = metric(client.Histogram, {
    name: 'lavoratore_do_replication_seconds',
    help: 'Time spent waiting for the replication of the writes of Durable Objects at the output gate.',
    labelNames: ['namespace']
  })

  const restores = metric(client.Counter, {
    name: 'lavoratore_do_restores_total',
    help: 'Number of Durable Objects restored from their replica, fully or page by page (paged).',
    labelNames: ['namespace', 'mode']
  })

  const eventCpu = metric(client.Histogram, {
    name: 'lavoratore_do_event_cpu_seconds',
    help: 'CPU time of the synchronous part of the events (calls, fetches and alarms) delivered to Durable Objects.',
    labelNames: ['namespace'],
    buckets: [0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 30]
  })

  const overloads = metric(client.Counter, {
    name: 'lavoratore_do_overloaded_total',
    help: 'Number of events rejected because a Durable Object was overloaded.',
    labelNames: ['namespace', 'reason']
  })

  const moves = metric(client.Counter, {
    name: 'lavoratore_do_moves_total',
    help: 'Number of moves of Durable Objects between Watt instances, by reason and outcome (moved, refused, failed).',
    labelNames: ['namespace', 'reason', 'outcome']
  })

  const moveDuration = metric(client.Histogram, {
    name: 'lavoratore_do_move_seconds',
    help: 'Duration of the moves of Durable Objects between Watt instances, from the rebinding of the placement to the activation on the new instance.',
    labelNames: ['reason'],
    buckets: [0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30]
  })

  return {
    activated (namespace) {
      activations.inc({ namespace })
    },
    evicted (namespace, reason) {
      evictions.inc({ namespace, reason })
    },
    called (namespace, result, start) {
      calls.inc({ namespace, result })
      callDuration.observe({ namespace }, Number(process.hrtime.bigint() - start) / 1e9)
    },
    routed (result) {
      routing.inc({ result })
    },
    leaseWait (milliseconds) {
      leaseWait.observe(milliseconds / 1000)
    },
    activationStep (step, milliseconds) {
      activationSteps.observe({ step }, milliseconds / 1000)
    },
    alarmLag (milliseconds) {
      alarmLag.observe(Math.max(milliseconds, 0) / 1000)
    },
    replicated (namespace, start) {
      replication.observe({ namespace }, Number(process.hrtime.bigint() - start) / 1e9)
    },
    restored (namespace, paged = false) {
      restores.inc({ namespace, mode: paged ? 'paged' : 'full' })
    },
    eventCpu (namespace, seconds) {
      eventCpu.observe({ namespace }, seconds)
    },
    overloaded (namespace, reason) {
      overloads.inc({ namespace, reason })
    },
    moved (namespace, reason, outcome, start = null) {
      moves.inc({ namespace, reason, outcome })

      if (start !== null) {
        moveDuration.observe({ reason }, Number(process.hrtime.bigint() - start) / 1e9)
      }
    },
    setHibernatedProvider (provider) {
      getHibernated = provider
    },
    setInstancesProvider (provider) {
      getInstances = provider
    },
    setMemoryProvider (provider) {
      getMemory = provider
    }
  }
}
