#!/usr/bin/env node

// Bumps every package of the workspace to the same version, regenerates the schemas and the types which embed it, and
// commits the result. The root package.json is the source of the current version.
//
// Usage: node scripts/bump-version.js <version|patch|minor|major|prerelease...> [github-user]

import { execFileSync } from 'node:child_process'
import { readdir, readFile, writeFile } from 'node:fs/promises'
import { resolve } from 'node:path'
import { inc, valid } from 'semver'

const root = resolve(import.meta.dirname, '..')
const releaseTypes = ['major', 'minor', 'patch', 'premajor', 'preminor', 'prepatch', 'prerelease']

const users = {
  mcollina: ['Matteo Collina', 'hello@matteocollina.com'],
  ShogunPanda: ['Paolo Insogna', 'paolo@cowtech.it']
}

function run (command, args) {
  execFileSync(command, args, { cwd: root, stdio: 'inherit' })
}

async function readJson (path) {
  return JSON.parse(await readFile(path, 'utf8'))
}

async function writeVersion (path, version) {
  const packageJson = await readJson(path)
  packageJson.version = version
  await writeFile(path, JSON.stringify(packageJson, null, 2) + '\n')
}

// Points the $schema URLs of the documentation to the new version
async function updateSchemaUrls (path, version) {
  const contents = await readFile(path, 'utf8')
  const updated = contents.replace(
    /(https:\/\/schemas\.platformatic\.dev\/@platformatic\/lavoratore(?:-[a-z]+)?\/)[^/"]+(\.json)/g,
    `$1${version}$2`
  )

  if (updated !== contents) {
    await writeFile(path, updated)
  }
}

const [, , requested, username = process.env.GITHUB_ACTOR] = process.argv

if (!requested) {
  console.error('Usage: node scripts/bump-version.js <version|patch|minor|major|prerelease...> [github-user]')
  process.exit(1)
}

const { version: current } = await readJson(resolve(root, 'package.json'))
const version = releaseTypes.includes(requested) ? inc(current, requested) : valid(requested.replace(/^v/, ''))

if (!version) {
  console.error(`Invalid version: ${requested}`)
  process.exit(1)
}

const packages = (await readdir(resolve(root, 'packages'), { withFileTypes: true }))
  .filter(entry => entry.isDirectory())
  .map(entry => resolve(root, 'packages', entry.name))

await writeVersion(resolve(root, 'package.json'), version)

for (const dir of packages) {
  await writeVersion(resolve(dir, 'package.json'), version)
  await updateSchemaUrls(resolve(dir, 'README.md'), version).catch(err => {
    if (err.code !== 'ENOENT') throw err
  })
}

for (const doc of await readdir(resolve(root, 'docs'))) {
  if (doc.endsWith('.md')) {
    await updateSchemaUrls(resolve(root, 'docs', doc), version)
  }
}

run('pnpm', ['-r', 'build'])

const [name, email] = users[username] ?? users.mcollina

if (process.env.GITHUB_ACTIONS === 'true') {
  run('git', ['config', 'user.name', name])
  run('git', ['config', 'user.email', email])
}

run('git', ['commit', '-a', '-m', `chore: Bumped v${version}.`, '-m', `Signed-off-by: ${name} <${email}>`])
