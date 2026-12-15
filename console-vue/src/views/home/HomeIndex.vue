<template>
  <div class="common-layout">
    <el-container>
      <el-header height="54px" style="padding: 0">
        <div class="header">
          <div @click="toMySpace" class="logo">拿个offer-SaaS短链接@马丁</div>
          <div style="display: flex; align-items: center">
            <el-select v-if="tenants.length" :model-value="tenantId" placeholder="选择租户"
                       style="width: 180px; margin-right: 12px" @change="selectTenant">
              <el-option v-for="tenant in tenants" :key="tenant.tenantId" :label="tenant.name" :value="tenant.tenantId" />
            </el-select>
            <el-button v-if="activeTenant" text @click="showMembers = true">租户成员</el-button>
            <el-button v-if="activeTenant?.role === 'ADMIN'" text @click="openTenantDialog(true)">重命名</el-button>
            <el-button text @click="openTenantDialog()">创建租户</el-button>
            <el-dropdown>
              <div class="block">
                <span
                    class="name-span"
                    style="text-decoration: none"
                >{{username}}</span
                >
              </div>
              <template #dropdown>
                <el-dropdown-menu>
                  <el-dropdown-item @click="toMine">个人信息</el-dropdown-item>
                  <el-dropdown-item divided @click="logout">退出</el-dropdown-item>
                </el-dropdown-menu>
              </template>
            </el-dropdown>
          </div>
        </div>
      </el-header>
      <el-main style="padding: 0">
        <div class="content-box">
          <RouterView v-if="activeTenant || route.name === 'Mine'" :key="tenantId || 'account'" class="content-space" />
          <section v-else style="padding: 32px; background: white">
            <el-alert v-if="loadError" :title="loadError" type="error" :closable="false" />
            <p v-if="loadingTenants">正在加载租户…</p>
            <template v-else-if="!tenants.length">
              <h2>你还没有加入租户</h2>
              <p>创建自己的租户，或请已有租户的管理员用你的用户名直接添加你。</p>
              <el-button type="primary" @click="openTenantDialog()">创建租户</el-button>
              <el-button @click="loadTenants">刷新租户列表</el-button>
            </template>
            <p v-else>请在顶部选择要进入的租户。</p>
          </section>
        </div>
      </el-main>
      <el-dialog v-model="showMembers" title="租户成员" destroy-on-close>
        <TenantMembers v-if="showMembers && activeTenant" :key="tenantId"
                       :can-manage="activeTenant.role === 'ADMIN'" @changed="loadTenants" />
      </el-dialog>
      <el-dialog v-model="showTenantDialog" :title="renaming ? '重命名租户' : '创建租户'" width="400px">
        <el-form @submit.prevent="saveTenant">
          <el-form-item label="租户名称">
            <el-input v-model="tenantName" maxlength="64" />
          </el-form-item>
          <el-button type="primary" native-type="submit" :loading="saving" :disabled="!tenantName.trim()">保存</el-button>
        </el-form>
      </el-dialog>
    </el-container>
  </div>
</template>

<script setup>
import { computed, onMounted, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import user from '@/api/modules/user'
import { createTenant, listTenants, renameTenant } from '@/api/modules/tenant'
import { removeKey, removeUsername, getUsername } from '@/core/auth.js'
import { getTenantId, setTenantId } from '@/core/tenant'
import TenantMembers from '@/views/tenant/TenantMembers.vue'
import { ElMessage } from 'element-plus'

const router = useRouter()
const route = useRoute()
const username = getUsername()
const tenants = ref([])
const tenantId = ref(getTenantId())
const activeTenant = computed(() => tenants.value.find((tenant) => tenant.tenantId === tenantId.value))
const loadingTenants = ref(true)
const loadError = ref('')
const showMembers = ref(false)
const showTenantDialog = ref(false)
const tenantName = ref('')
const renaming = ref(false)
const saving = ref(false)
let latestLoad = 0

function selectTenant(id) {
  if (id === tenantId.value) return
  showMembers.value = false
  setTenantId(id)
  tenantId.value = id
}

async function loadTenants() {
  const request = ++latestLoad
  loadError.value = ''
  loadingTenants.value = true
  try {
    const { data } = await listTenants()
    if (request !== latestLoad) return
    if (data.code !== '0') throw new Error(data.message)
    tenants.value = data.data
    if (!activeTenant.value) selectTenant(tenants.value.length === 1 ? tenants.value[0].tenantId : null)
  } catch (failure) {
    if (request === latestLoad) loadError.value = failure.response?.data?.message || failure.message
  } finally {
    if (request === latestLoad) loadingTenants.value = false
  }
}

function openTenantDialog(rename = false) {
  renaming.value = rename
  tenantName.value = rename ? activeTenant.value.name : ''
  showTenantDialog.value = true
}

async function saveTenant() {
  if (saving.value || !tenantName.value.trim()) return
  saving.value = true
  try {
    const { data } = await (renaming.value ? renameTenant(tenantName.value) : createTenant(tenantName.value))
    if (data.code !== '0') throw new Error(data.message)
    showTenantDialog.value = false
    await loadTenants()
    if (!renaming.value && tenants.value.some((tenant) => tenant.tenantId === data.data.tenantId)) {
      selectTenant(data.data.tenantId)
      toMySpace()
    }
  } catch (failure) {
    if (failure.code !== 'ERR_CANCELED') ElMessage.error(failure.response?.data?.message || failure.message)
  } finally {
    saving.value = false
  }
}

async function logout() {
  await user.logout()
  removeUsername()
  removeKey()
  localStorage.removeItem('token')
  localStorage.removeItem('username')
  selectTenant(null)
  router.push('/login')
}

function toMine() {
  router.push('/home/account')
}

function toMySpace() {
  router.push('/home/space')
}

onMounted(loadTenants)
</script>

<style lang="scss" scoped>
.el-container {
  height: 100vh;

  .el-aside {
    border: 0;
    background-color: #0e5782;

    ul {
      border: 0px;
    }
  }

  .el-main {
    background-color: #e8e8e8;
  }
}

.header {
  color: rgba(0,0,0,.85);
  background-color: #252b30;
  padding: 0 0 0 20px;
  height: 100%;
  display: flex;
  align-items: center;
  justify-content: space-between;

  .block {
    cursor: pointer;
    display: flex;
    align-items: center;
    border: 0px;
  }
}

.content-box {
  height: calc(100vh - 50px);
  background-color: white;
}

:deep(.el-tooltip__trigger:focus-visible) {
  outline: unset;
}

.logo {
  font-size: 15px;
  font-weight: 600;
  color: #e8e8e8;
  font-family: Helvetica, Tahoma, Arial, 'PingFang SC', 'Hiragino Sans GB', 'Heiti SC',
    'Microsoft YaHei', 'WenQuanYi Micro Hei';
  // font-family: 'Helvetica Neue', Helvetica, STHeiTi, Arial, sans-serif;
  cursor: pointer;
}

.logo:hover {
  color: #fff;
}

.link-span {
  color: #fff;
  opacity: .6;
  margin-right: 30px;
  font-size: 16px;
  font-family: 'Helvetica Neue', Helvetica, STHeiTi, Arial, sans-serif;
  cursor: pointer;
  text-decoration: none;
}

.link-span:hover {
  text-decoration: underline !important;
  opacity: 1;
  color: #fff;
}

.name-span {
  color: #fff;
  opacity: .6;
  margin-right: 30px;
  font-size: 12px;
  font-family: 'Helvetica Neue', Helvetica, STHeiTi, Arial, sans-serif;
  cursor: pointer;
  text-decoration: none;
  overflow: hidden;
  white-space: nowrap;
  text-overflow: ellipsis;
}

.avatar {
  transform: translateY(-2px);
}
</style>
