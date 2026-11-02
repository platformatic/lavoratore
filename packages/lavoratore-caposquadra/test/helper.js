import { existsSync } from 'node:fs'
import { mkdir, symlink } from 'node:fs/promises'
import { resolve } from 'node:path'

const packageRoot = resolve(import.meta.dirname, '..')
export const fixturesDir = resolve(import.meta.dirname, 'fixtures')

// Fixtures load the capability by name, so it must be resolvable from node_modules
export async function linkPackage () {
  const destination = resolve(packageRoot, 'node_modules/@platformatic/lavoratore-caposquadra')

  if (existsSync(destination)) {
    return
  }

  await mkdir(resolve(destination, '..'), { recursive: true })
  await symlink(packageRoot, destination, 'dir')
}
