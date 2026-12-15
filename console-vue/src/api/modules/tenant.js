import http from '../axios'

export function listTenants() {
  return http.get('/tenant/mine')
}

export function createTenant(name) {
  return http.post('/tenant', { name })
}

export function renameTenant(name) {
  return http.put('/tenant', { name })
}

export function listMembers() {
  return http.get('/tenant/member')
}

export function addMember(username) {
  return http.post('/tenant/member', { username })
}

export function changeMemberRole(userId, role) {
  return http.put(`/tenant/member/${userId}/role`, { role })
}

export function removeMember(userId) {
  return http.delete(`/tenant/member/${userId}`)
}
