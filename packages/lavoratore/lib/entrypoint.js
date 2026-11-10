import { existsSync } from 'node:fs'
import { readFile } from 'node:fs/promises'
import { dirname, resolve } from 'node:path'

const entrypointCandidates = ['src/index', 'src/worker', 'index', 'worker'].flatMap(base =>
  ['js', 'mjs', 'ts', 'mts'].map(ext => `${base}.${ext}`)
)

async function findEntrypoint (root) {
  try {
    const { main } = JSON.parse(await readFile(resolve(root, 'package.json'), 'utf-8'))

    if (typeof main === 'string') {
      return resolve(root, main)
    }
  } catch {
    // No package.json, continue with autodetection
  }

  const candidate = entrypointCandidates.find(file => existsSync(resolve(root, file)))
  return candidate ? resolve(root, candidate) : null
}

// The entrypoint of the Worker: lavoratore.main, then main of the Wrangler configuration file, relative to the file
// itself as in Wrangler, then main of the package.json, then the usual file names
export async function resolveEntrypoint (root, options, wranglerPath, wrangler) {
  if (options.main) {
    return resolve(root, options.main)
  }

  if (wrangler.main) {
    return resolve(dirname(wranglerPath), wrangler.main)
  }

  return findEntrypoint(root)
}
