<template>
  <div class="app-container">
    <el-card shadow="never" class="mb12">
      <template #header>
        <span class="card-title">私聊黑名单管理</span>
        <span class="card-tip">经 account 服转发，RPC 直调 chat 节点（HMAC 签名，docs/refactor/45）</span>
      </template>

      <el-form :inline="true">
        <el-form-item label="玩家 roleId">
          <el-input-number
            v-model="queryRoleId"
            :min="1"
            :controls="false"
            placeholder="黑名单归属者 roleId"
            style="width: 220px"
            @keyup.enter="handleList"
          />
        </el-form-item>
        <el-form-item>
          <el-button type="primary" :loading="loading" @click="handleList">
            <el-icon class="mr4"><Search /></el-icon>查询
          </el-button>
        </el-form-item>
      </el-form>

      <el-table v-if="entries.length" v-loading="loading" :data="entries" border>
        <el-table-column label="被拉黑 roleId" prop="roleId" width="140" />
        <el-table-column label="昵称快照" prop="name" min-width="140" show-overflow-tooltip />
        <el-table-column label="拉黑时间" width="180">
          <template #default="{ row }">{{ fmtTime(row.blockTime) }}</template>
        </el-table-column>
        <el-table-column label="操作" width="120" fixed="right">
          <template #default="{ row }">
            <el-popconfirm title="确认强制解除该拉黑关系？" @confirm="handleRemove(row)">
              <template #reference>
                <el-button link type="warning" size="small">强制解除</el-button>
              </template>
            </el-popconfirm>
          </template>
        </el-table-column>
      </el-table>

      <el-empty v-else-if="searched && !loading" description="该玩家黑名单为空" :image-size="80" />

      <div v-if="searched && entries.length" class="list-meta">
        共 {{ entries.length }} 条 / 上限 {{ blockLimit }}
        <el-popconfirm title="确认清空该玩家全部黑名单？" @confirm="handleClear">
          <template #reference>
            <el-button link type="danger" size="small">清空全部</el-button>
          </template>
        </el-popconfirm>
      </div>
    </el-card>

    <el-card shadow="never">
      <template #header>
        <span class="card-title">强制拉黑</span>
        <span class="card-tip">跳过数量上限，chat 侧留审计标记（by_gm + operator）</span>
      </template>

      <el-form :inline="true">
        <el-form-item label="归属 roleId">
          <el-input-number v-model="addForm.roleId" :min="1" :controls="false" style="width: 180px" />
        </el-form-item>
        <el-form-item label="目标 roleId">
          <el-input-number v-model="addForm.targetRoleId" :min="1" :controls="false" style="width: 180px" />
        </el-form-item>
        <el-form-item label="昵称快照">
          <el-input v-model="addForm.targetName" placeholder="展示用，可空" style="width: 180px" clearable />
        </el-form-item>
        <el-form-item>
          <el-button type="danger" :loading="adding" @click="handleAdd">
            <el-icon class="mr4"><CirclePlus /></el-icon>拉黑
          </el-button>
        </el-form-item>
      </el-form>
    </el-card>
  </div>
</template>

<script setup name="GmChatBlock">
import { Search, CirclePlus } from '@element-plus/icons-vue'
import { listBlock, addBlock, removeBlock, clearBlock } from '@/api/gm/chatBlock'

const { proxy } = getCurrentInstance()

// 服务端统一错误码（GameError）：成功恒为 200
const GAME_OK = 200
const CHAT_BLOCK_NOT_FOUND = 8012

const loading = ref(false)
const adding = ref(false)
const searched = ref(false)
const queryRoleId = ref(undefined)
const entries = ref([])
const blockLimit = ref(100)

const addForm = ref({
  roleId: undefined,
  targetRoleId: undefined,
  targetName: ''
})

function handleList() {
  if (!queryRoleId.value || queryRoleId.value <= 0) {
    proxy.$modal.msgWarning('请输入要查询的 roleId')
    return
  }
  loading.value = true
  listBlock({ roleId: queryRoleId.value, limit: 200 }).then(res => {
    const data = res.data || {}
    if (Number(data.code) !== GAME_OK) {
      proxy.$modal.msgError(data.message || `查询失败 code=${data.code}`)
      entries.value = []
      return
    }
    entries.value = (data.entries || []).map(e => ({
      roleId: String(e.roleId || ''),
      name: String(e.name || ''),
      blockTime: String(e.blockTime || '0')
    }))
    blockLimit.value = Number(data.limit || 100)
    searched.value = true
  }).finally(() => {
    loading.value = false
  })
}

function handleAdd() {
  if (!addForm.value.roleId || !addForm.value.targetRoleId) {
    proxy.$modal.msgWarning('请填写归属 roleId 与目标 roleId')
    return
  }
  adding.value = true
  addBlock({
    roleId: addForm.value.roleId,
    targetRoleId: addForm.value.targetRoleId,
    targetName: addForm.value.targetName || ''
  }).then(res => {
    const data = res.data || {}
    if (Number(data.code) === GAME_OK) {
      proxy.$modal.msgSuccess('已拉黑')
      // 拉黑的正好是当前查询对象时刷新列表
      if (searched.value && queryRoleId.value === addForm.value.roleId) {
        handleList()
      }
    } else {
      proxy.$modal.msgError(data.message || `拉黑失败 code=${data.code}`)
    }
  }).finally(() => {
    adding.value = false
  })
}

function handleRemove(row) {
  removeBlock({ roleId: queryRoleId.value, targetRoleId: Number(row.roleId) }).then(res => {
    const data = res.data || {}
    if (Number(data.code) === GAME_OK || Number(data.code) === CHAT_BLOCK_NOT_FOUND) {
      proxy.$modal.msgSuccess('已解除')
      handleList()
    } else {
      proxy.$modal.msgError(data.message || `解除失败 code=${data.code}`)
    }
  })
}

function handleClear() {
  clearBlock({ roleId: queryRoleId.value }).then(res => {
    const data = res.data || {}
    if (Number(data.code) === GAME_OK) {
      proxy.$modal.msgSuccess('已清空')
      handleList()
    } else {
      proxy.$modal.msgError(data.message || `清空失败 code=${data.code}`)
    }
  })
}

function fmtTime(ms) {
  const n = Number(ms)
  if (!n) return '—'
  return new Date(n).toLocaleString()
}
</script>

<style scoped>
.mb12 {
  margin-bottom: 12px;
}

.mr4 {
  margin-right: 4px;
}

.card-title {
  font-weight: 600;
}

.card-tip {
  margin-left: 12px;
  font-size: 12px;
  color: #909399;
}

.list-meta {
  margin-top: 8px;
  font-size: 12px;
  color: #909399;
  display: flex;
  align-items: center;
  gap: 12px;
}
</style>
