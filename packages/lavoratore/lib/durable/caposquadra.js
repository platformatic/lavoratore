import { getMessaging } from '@platformatic/globals'

export const defaultCaposquadra = 'lavoratore-caposquadra'

// Handled by the Lavoratore applications: lavoratore-caposquadra asks for the member options after it restarted, and
// delivers the alarms it claimed
export const kPlacementMessage = 'plt:lavoratore:placement'
export const kAlarmMessage = 'plt:lavoratore:alarm'

// Handled by lavoratore-caposquadra
export const kJoinMessage = 'join'

// The options of the coordinator member of an application, which lavoratore-caposquadra runs for the whole Watt
// instance. They are resolved by the application, so the defaults are only applied in one place.
export function memberOptions (config) {
  const { caposquadra, redis, keyPrefix, memberId, address, ttl, strategy } = config.placement
  return { application: config.application, caposquadra, redis, keyPrefix, memberId, address, ttl, strategy, leaseTtl: config.leaseTtl }
}

// Registers the member of the application with lavoratore-caposquadra, which refreshes its record from now on, with the
// namespaces the application hosts. Resolves once the record is written, so the Watt instance can receive objects as
// soon as the application starts. Called again when the namespaces change.
export function joinCaposquadra (config, namespaces) {
  return getMessaging().send(config.placement.caposquadra, kJoinMessage, { ...memberOptions(config), namespaces })
}
