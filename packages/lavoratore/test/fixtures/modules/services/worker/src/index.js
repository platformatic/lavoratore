import { WorkerEntrypoint, exports } from 'cloudflare:workers'
import data from './blob.bin'
import text from './hello.txt'
import kernel from './kernel.wasm'
import notes from './notes.md'
import html from './page.html'
import query from './query.sql'

export class Greeter extends WorkerEntrypoint {
  greet () {
    return `Hello ${this.ctx.props.name ?? 'world'}`
  }
}

export default {
  async fetch (request) {
    const { pathname } = new URL(request.url)

    switch (pathname) {
      case '/wasm': {
        const instance = await WebAssembly.instantiate(kernel, {})
        return Response.json({ module: kernel instanceof WebAssembly.Module, answer: instance.exports.answer() })
      }
      case '/text':
        return Response.json({ text, html, query, notes })
      case '/data':
        return Response.json({ buffer: data instanceof ArrayBuffer, bytes: Array.from(new Uint8Array(data)) })
      case '/exports':
        return Response.json({ keys: Object.keys(exports), greeting: await exports.Greeter({ props: { name: 'Alice' } }).greet() })
      default:
        return new Response('Not found', { status: 404 })
    }
  }
}
