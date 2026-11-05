// The Worker of the R2 tutorial of Cloudflare, plus listing and multipart uploads:
// https://developers.cloudflare.com/r2/api/workers/workers-api-usage/
export default {
  async fetch (request, env) {
    const url = new URL(request.url)
    const key = decodeURIComponent(url.pathname.slice(1))

    if (url.searchParams.has('list')) {
      const listed = await env.BUCKET.list({
        prefix: url.searchParams.get('prefix') ?? undefined,
        delimiter: url.searchParams.get('delimiter') ?? undefined,
        include: ['httpMetadata', 'customMetadata']
      })

      return Response.json({
        keys: listed.objects.map(object => object.key),
        prefixes: listed.delimitedPrefixes,
        metadata: listed.objects.map(object => object.customMetadata),
        truncated: listed.truncated
      })
    }

    if (url.searchParams.has('multipart')) {
      const upload = await env.BUCKET.createMultipartUpload(key, { httpMetadata: request.headers })
      const size = Number(url.searchParams.get('multipart'))
      const parts = []

      for (const [partNumber, fill] of [[1, 'a'], [2, 'b']]) {
        parts.push(await env.BUCKET.resumeMultipartUpload(key, upload.uploadId).uploadPart(partNumber, fill.repeat(size)))
      }

      const object = await upload.complete(parts)
      return Response.json({ size: object.size, etag: object.etag })
    }

    switch (request.method) {
      case 'PUT': {
        const object = await env.BUCKET.put(key, request.body, {
          httpMetadata: request.headers,
          customMetadata: { uploadedBy: request.headers.get('x-user') ?? 'anonymous' },
          onlyIf: request.headers
        })

        if (!object) {
          return new Response('Precondition Failed', { status: 412 })
        }

        return Response.json({ key: object.key, size: object.size, etag: object.etag }, { headers: { etag: object.httpEtag } })
      }

      case 'GET':
      case 'HEAD': {
        const object = await env.BUCKET.get(key, { onlyIf: request.headers, range: request.headers })

        if (object === null) {
          return new Response('Object Not Found', { status: 404 })
        }

        const headers = new Headers()
        object.writeHttpMetadata(headers)
        headers.set('etag', object.httpEtag)
        headers.set('x-uploaded-by', object.customMetadata.uploadedBy ?? '')

        // The conditions did not hold
        if (!('body' in object)) {
          const status = request.headers.has('if-none-match') || request.headers.has('if-modified-since') ? 304 : 412
          return new Response(null, { status, headers })
        }

        if (request.headers.has('range')) {
          const { offset, length } = object.range
          headers.set('content-range', `bytes ${offset}-${offset + length - 1}/${object.size}`)
          return new Response(object.body, { status: 206, headers })
        }

        return new Response(object.body, { headers })
      }

      case 'DELETE':
        await env.BUCKET.delete(key.includes(',') ? key.split(',') : key)
        return new Response(null, { status: 204 })

      default:
        return new Response('Method Not Allowed', { status: 405, headers: { allow: 'PUT, GET, HEAD, DELETE' } })
    }
  }
}
