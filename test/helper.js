import { create, transform } from '@platformatic/runtime'
import { existsSync } from 'node:fs'
import { mkdir, symlink } from 'node:fs/promises'
import { resolve } from 'node:path'

const packageRoot = resolve(import.meta.dirname, '..')
export const fixturesDir = resolve(import.meta.dirname, 'fixtures')

// Fixtures load the capability by name, so it must be resolvable from node_modules
export async function linkPackage () {
  const destination = resolve(packageRoot, 'node_modules/@platformatic/lavoratore')

  if (existsSync(destination)) {
    return
  }

  await mkdir(resolve(destination, '..'), { recursive: true })
  await symlink(packageRoot, destination, 'dir')
}

export async function createRuntime (t, fixture) {
  await linkPackage()

  const root = resolve(fixturesDir, fixture)
  const runtime = await create(root, 'platformatic.runtime.json', {
    setupSignals: false,
    async transform (config, ...args) {
      config = await transform(config, ...args)
      config.server = { ...config.server, hostname: '127.0.0.1', port: 0 }
      config.logger = { ...config.logger, level: process.env.PLT_TESTS_DEBUG === 'true' ? 'trace' : 'fatal' }
      return config
    }
  })

  t.after(() => runtime.close())

  const url = await runtime.start()
  return { runtime, root, url }
}
