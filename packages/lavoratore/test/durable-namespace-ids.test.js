import { ok, strictEqual, throws } from 'node:assert'
import { test } from 'node:test'
import { createApplicationKey, idFromName, isValidId } from '../lib/durable/ids.js'
import { DurableObjectId, DurableObjectNamespace } from '../lib/durable/namespace.js'

function createNamespace (secret = 'secret', application = 'app') {
  const key = createApplicationKey(secret, application)
  return { key, namespace: new DurableObjectNamespace({ router: {}, application, className: 'Counter', key }) }
}

test('the ID of a name is the same each time, and the one derived from the key', () => {
  const { key, namespace } = createNamespace()
  const first = namespace.idFromName('alpha')
  const second = namespace.idFromName('alpha')

  strictEqual(first.toString(), idFromName(key, 'alpha'))
  strictEqual(second.toString(), first.toString())
  strictEqual(second.name, 'alpha')
  ok(first !== second)
  ok(first.equals(second))
  ok(namespace.idFromName('beta').toString() !== first.toString())
})

test('a name which is not remembered anymore still gives its ID', () => {
  const { key, namespace } = createNamespace()
  const first = namespace.idFromName('name-0').toString()

  for (let i = 1; i <= 10050; i++) {
    namespace.idFromName(`name-${i}`)
  }

  strictEqual(namespace.idFromName('name-0').toString(), first)
  strictEqual(namespace.idFromName('name-10050').toString(), idFromName(key, 'name-10050'))
})

test('a namespace takes the IDs it made, by name, at random and from a string', () => {
  const { key, namespace } = createNamespace()
  const unique = namespace.newUniqueId()

  ok(isValidId(key, unique.toString()))
  ok(namespace.get(namespace.idFromName('alpha')))
  ok(namespace.get(unique))
  ok(namespace.get(namespace.idFromString(unique.toString())))
  ok(namespace.getByName('alpha'))
})

test('a namespace takes the ID another namespace of the same application made, and refuses the others', () => {
  const { namespace } = createNamespace()
  const { namespace: sibling } = createNamespace()
  const { namespace: foreign } = createNamespace('another secret')
  const forged = new DurableObjectId('0'.repeat(64))
  const claimed = new DurableObjectId('0'.repeat(64), undefined, createApplicationKey('secret', 'app'))

  ok(namespace.get(sibling.idFromName('alpha')))
  throws(() => namespace.get(foreign.idFromName('alpha')), /not a Durable Object ID of this namespace/)
  throws(() => namespace.get(foreign.newUniqueId()), /not a Durable Object ID of this namespace/)
  throws(() => namespace.get(forged), /not a Durable Object ID of this namespace/)
  // An ID built with a key which is equal to the one of the namespace, and is not it
  throws(() => namespace.get(claimed), /not a Durable Object ID of this namespace/)
  throws(() => namespace.get(namespace.idFromName('alpha').toString()), /not a Durable Object ID of this namespace/)
  throws(() => namespace.idFromString(foreign.newUniqueId().toString()), /Invalid Durable Object ID/)
  throws(() => namespace.idFromString('not an id'), /Invalid Durable Object ID/)
})
