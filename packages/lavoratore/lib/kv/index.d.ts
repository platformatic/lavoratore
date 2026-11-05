import type { KVNamespace } from '../shims/workers.d.ts'

// An entry of the JSON array of "wrangler kv bulk put"
export interface KVBulkEntry {
  key: string
  value: string
  expiration?: number
  expiration_ttl?: number
  metadata?: unknown
  base64?: boolean
}

export interface KVExportedEntry {
  key: string
  value: string
  base64: true
  expiration?: number
  metadata?: unknown
}

export declare function importKV (namespace: KVNamespace, data: KVBulkEntry[] | string | Uint8Array): Promise<{ count: number }>
export declare function exportKV (namespace: KVNamespace): Promise<KVExportedEntry[]>
