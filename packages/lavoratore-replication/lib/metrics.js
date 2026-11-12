const noop = () => {}

export const noopMetrics = {
  syncQueued: noop,
  restored: noop,
  pageMissed: noop,
  filled: noop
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

  // start is a process.hrtime.bigint() value
  return {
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
    }
  }
}
