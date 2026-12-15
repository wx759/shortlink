const selectionKey = 'shortlink.selectedTenant'
let version = 0

export function getTenantId() {
  return sessionStorage.getItem(selectionKey)
}

export function setTenantId(tenantId) {
  if (tenantId === getTenantId()) return
  if (tenantId) sessionStorage.setItem(selectionKey, tenantId)
  else sessionStorage.removeItem(selectionKey)
  version += 1
}

export function tenantVersion() {
  return version
}
