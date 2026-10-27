import { WorkerEntrypoint } from 'cloudflare:workers'

export default class extends WorkerEntrypoint {
  add (a, b) {
    return a + b
  }

  fetch (request) {
    return new Response(`calc ${new URL(request.url).pathname}`)
  }
}
