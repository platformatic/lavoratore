const noop = () => {}

export const noopMetrics = {
  syncQueued: noop
}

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

  return {
    // start is a process.hrtime.bigint() value
    syncQueued (start) {
      queue.observe(Number(process.hrtime.bigint() - start) / 1e9)
    }
  }
}
