// Starts a Watt instance (a member of the cluster) in a child process, so that tests can kill it
import { create, transform } from '@platformatic/runtime'

const runtime = await create(import.meta.dirname, 'platformatic.runtime.json', {
  setupSignals: false,
  async transform (config, ...args) {
    config = await transform(config, ...args)
    config.server = { ...config.server, hostname: '127.0.0.1', port: 0 }
    config.logger = { ...config.logger, level: process.env.PLT_TESTS_DEBUG === 'true' ? 'debug' : 'warn' }
    return config
  }
})

const url = await runtime.start()
process.send({ url })

process.on('message', async message => {
  if (message === 'close') {
    await runtime.close()
    process.exit(0)
  }

  // Changes the number of workers of the objects application while the Watt instance runs
  if (message?.workers) {
    await runtime.updateApplicationsResources([{ application: 'objects', workers: message.workers }])
    process.send({ workers: message.workers })
  }
})
