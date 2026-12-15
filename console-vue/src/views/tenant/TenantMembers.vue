<template>
  <section>
    <h2>租户成员</h2>
    <el-form v-if="canManage" inline @submit.prevent="add">
      <el-form-item label="已注册用户名">
        <el-input v-model="username" maxlength="256" />
      </el-form-item>
      <el-button type="primary" native-type="submit" :loading="working" :disabled="!username.trim()">添加成员</el-button>
    </el-form>
    <el-alert v-if="error" :title="error" type="error" :closable="false" />
    <el-table :data="members" v-loading="loading" empty-text="暂无成员">
      <el-table-column prop="username" label="用户名" />
      <el-table-column label="角色">
        <template #default="{ row }">
          <el-select
            v-if="canManage" :model-value="row.role" :disabled="working"
            @change="(role) => mutate(() => changeMemberRole(row.userId, role))"
          >
            <el-option label="管理员" value="ADMIN" />
            <el-option label="成员" value="MEMBER" />
          </el-select>
          <span v-else>{{ row.role === 'ADMIN' ? '管理员' : '成员' }}</span>
        </template>
      </el-table-column>
      <el-table-column v-if="canManage" label="操作">
        <template #default="{ row }">
          <el-popconfirm title="移除这个成员？" @confirm="mutate(() => removeMember(row.userId))">
            <template #reference>
              <el-button text type="danger" :disabled="working">移除</el-button>
            </template>
          </el-popconfirm>
        </template>
      </el-table-column>
    </el-table>
  </section>
</template>

<script setup>
import { onMounted, ref } from 'vue'
import { addMember, changeMemberRole, listMembers, removeMember } from '@/api/modules/tenant'

defineProps({ canManage: Boolean })
const emit = defineEmits(['changed'])
const username = ref('')
const members = ref([])
const loading = ref(false)
const working = ref(false)
const error = ref('')

async function refresh() {
  loading.value = true
  try {
    const { data } = await listMembers()
    if (data.code !== '0') throw new Error(data.message)
    members.value = data.data
  } catch (failure) {
    if (failure.code !== 'ERR_CANCELED') error.value = failure.response?.data?.message || failure.message
  } finally {
    loading.value = false
  }
}

async function mutate(operation) {
  error.value = ''
  working.value = true
  try {
    const { data } = await operation()
    if (data.code !== '0') throw new Error(data.message)
    username.value = ''
    await refresh()
    emit('changed')
  } catch (failure) {
    if (failure.code !== 'ERR_CANCELED') error.value = failure.response?.data?.message || failure.message
  } finally {
    working.value = false
  }
}

function add() {
  if (username.value.trim() && !working.value) mutate(() => addMember(username.value.trim()))
}

onMounted(refresh)
</script>
