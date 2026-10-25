<template>
  <div class="app-container">
    <el-card shadow="never">
      <template #header>
        <span>上传 Java 补丁</span>
        <span class="header-tip">多文件一次提交，经 account 编译并热更到目标节点</span>
      </template>
      <el-form label-width="100px">
        <el-row :gutter="20">
          <el-col :span="6">
            <el-form-item label="目标服务">
              <el-select v-model="uploadForm.serverType" style="width: 100%" @change="onServerTypeChange">
                <el-option label="game（游戏服）" value="game" />
                <el-option label="chat（聊天服）" value="chat" />
                <el-option label="gateway（网关）" value="gateway" />
                <el-option label="account（账号服）" value="account" />
              </el-select>
            </el-form-item>
          </el-col>
          <el-col :span="10">
            <el-form-item label="补丁标题">
              <el-input v-model="uploadForm.title" placeholder="可选，默认自动生成" clearable />
            </el-form-item>
          </el-col>
          <el-col :span="8">
            <el-form-item label=" ">
              <el-button
                type="primary"
                :loading="uploadLoading"
                v-hasPermi="['gm:hotfix:push']"
                @click="handleUpload"
              >上传创建草稿</el-button>
            </el-form-item>
          </el-col>
        </el-row>
        <el-form-item label="源文件">
          <el-upload
            drag
            multiple
            accept=".java"
            :auto-upload="false"
            :file-list="pendingFiles"
            :on-change="onFileChange"
            :on-remove="onFileRemove"
          >
            <el-icon class="el-icon--upload"><upload-filled /></el-icon>
            <div class="el-upload__text">拖拽或点击选择 .java 文件</div>
          </el-upload>
        </el-form-item>
        <el-table v-if="pendingRows.length" :data="pendingRows" size="small" border>
          <el-table-column prop="fqcn" label="类全限定名（解析预览）" min-width="280" show-overflow-tooltip />
          <el-table-column prop="name" label="文件名" width="200" show-overflow-tooltip />
          <el-table-column prop="sizeLabel" label="大小" width="100" />
          <el-table-column label="操作" width="80">
            <template #default="{ row }">
              <el-button link type="danger" @click="removePending(row.uid)">移除</el-button>
            </template>
          </el-table-column>
        </el-table>
      </el-form>
    </el-card>

    <el-card shadow="never" style="margin-top: 16px">
      <template #header>
        <span>节点列表</span>
        <span class="header-tip">跟随上方「目标服务」下拉框，仅供查看各节点当前状态</span>
        <el-button link type="primary" style="float: right" @click="loadNodes">刷新</el-button>
      </template>
      <el-table v-loading="nodesLoading" :data="nodeRows" size="small" border>
        <el-table-column prop="serverId" label="服务器ID" width="100" />
        <el-table-column prop="buildId" label="构建指纹" min-width="200" show-overflow-tooltip />
        <el-table-column prop="activePatchIds" label="已生效补丁" min-width="240" show-overflow-tooltip />
        <template #empty>{{ nodesEmptyTip }}</template>
      </el-table>
    </el-card>

    <el-card shadow="never" style="margin-top: 16px">
      <template #header>
        <span>补丁列表</span>
        <el-button link type="primary" style="float: right" @click="loadPatches">刷新</el-button>
      </template>
      <el-form :inline="true" size="small" class="filter-form">
        <el-form-item label="服务">
          <el-select v-model="listQuery.serverType" clearable placeholder="全部" style="width: 140px" @change="loadPatches">
            <el-option label="game（游戏服）" value="game" />
            <el-option label="chat（聊天服）" value="chat" />
            <el-option label="gateway（网关）" value="gateway" />
            <el-option label="account（账号服）" value="account" />
          </el-select>
        </el-form-item>
        <el-form-item label="状态">
          <el-select v-model="listQuery.status" clearable placeholder="全部" style="width: 160px" @change="loadPatches">
            <el-option label="草稿（DRAFT）" value="DRAFT" />
            <el-option label="灰度中（GRAY）" value="GRAY" />
            <el-option label="已生效（ACTIVE）" value="ACTIVE" />
            <el-option label="待确认（PENDING_CONFIRM）" value="PENDING_CONFIRM" />
            <el-option label="已撤销（REVERTED）" value="REVERTED" />
          </el-select>
        </el-form-item>
      </el-form>
      <el-table v-loading="listLoading" :data="patchList" size="small" border row-key="patchId">
        <el-table-column type="expand">
          <template #default="{ row }">
            <div v-loading="row._detailLoading" class="expand-box">
              <div v-if="showSteps(row.status)">
                <div class="expand-title">发布进度（{{ statusLabel(row.status) }}）</div>
                <el-steps :active="stepActive(row.status)" finish-status="success" simple style="max-width: 720px; margin-bottom: 16px">
                  <el-step title="草稿" description="已上传，未推送" />
                  <el-step title="灰度" description="推送到选中的单个节点" />
                  <el-step title="全量生效" description="推送到全部节点" />
                </el-steps>
              </div>
              <div v-if="row._applyLogs && row._applyLogs.length">
                <div class="expand-title">应用结果</div>
                <el-table :data="row._applyLogs" size="small" border>
                  <el-table-column prop="serverId" label="服务器ID" width="90" />
                  <el-table-column prop="result" label="结果" width="90">
                    <template #default="{ row: log }">
                      <el-tag :type="log.result === 'SUCCESS' ? 'success' : 'danger'" size="small">{{ log.result === 'SUCCESS' ? '成功' : '失败' }}</el-tag>
                    </template>
                  </el-table-column>
                  <el-table-column prop="buildId" label="构建ID" min-width="160" show-overflow-tooltip />
                  <el-table-column prop="applyTime" label="时间" width="170" />
                  <el-table-column prop="message" label="详情" min-width="200" show-overflow-tooltip />
                </el-table>
              </div>
              <div v-if="row._lastError" class="expand-title" style="margin-top: 12px">最近失败详情</div>
              <pre v-if="row._lastError" class="result-view">{{ row._lastError }}</pre>
            </div>
          </template>
        </el-table-column>
        <el-table-column prop="patchId" label="补丁ID" width="160" />
        <el-table-column prop="title" label="标题" min-width="140" show-overflow-tooltip />
        <el-table-column prop="serverType" label="服务" width="120">
          <template #default="{ row }">
            {{ serverTypeLabel(row.serverType) }}
          </template>
        </el-table-column>
        <el-table-column prop="status" label="状态" width="130">
          <template #default="{ row }">
            <el-tag :type="statusTagType(row.status)" size="small">{{ statusLabel(row.status) }}</el-tag>
          </template>
        </el-table-column>
        <el-table-column label="涉及类" min-width="200" show-overflow-tooltip>
          <template #default="{ row }">
            {{ (row.fqcns || []).join(', ') }}
          </template>
        </el-table-column>
        <el-table-column prop="createBy" label="提交人" width="100" />
        <el-table-column prop="createTime" label="创建时间" width="170" />
        <el-table-column label="操作" width="280" fixed="right">
          <template #default="{ row }">
            <el-button
              v-if="row.status === 'DRAFT' || row.status === 'GRAY'"
              link
              type="primary"
              v-hasPermi="['gm:hotfix:push']"
              :loading="row._grayLoading"
              @click="handleGray(row)"
            >灰度</el-button>
            <el-button
              v-if="row.status === 'DRAFT' || row.status === 'GRAY'"
              link
              type="success"
              v-hasPermi="['gm:hotfix:push']"
              :loading="row._pubLoading"
              @click="handlePublish(row)"
            >全量</el-button>
            <el-button
              v-if="row.status === 'PENDING_CONFIRM'"
              link
              type="warning"
              v-hasPermi="['gm:hotfix:push']"
              :loading="row._confirmLoading"
              @click="handleConfirm(row)"
            >确认</el-button>
            <el-button
              v-if="row.status === 'GRAY' || row.status === 'ACTIVE'"
              link
              type="danger"
              v-hasPermi="['gm:hotfix:revert']"
              :loading="row._revLoading"
              @click="handleRevert(row)"
            >撤销</el-button>
            <el-button link type="info" @click="loadPatchDetail(row)">展开日志</el-button>
          </template>
        </el-table-column>
      </el-table>
      <pagination
        v-show="total > 0"
        v-model:page="listQuery.pageNum"
        v-model:limit="listQuery.pageSize"
        :total="total"
        @pagination="loadPatches"
      />
    </el-card>

    <el-dialog v-model="grayDialog.visible" title="灰度发布 - 选择目标节点" width="640px" append-to-body>
      <div v-if="grayDialog.patch" class="gray-summary">
        <span>补丁：{{ grayDialog.patch.patchId }}（{{ grayDialog.patch.title }}）</span>
        <span>服务：{{ serverTypeLabel(grayDialog.patch.serverType) }}</span>
        <span>当前状态：{{ statusLabel(grayDialog.patch.status) }}</span>
      </div>
      <el-alert
        type="info"
        :closable="false"
        title="灰度会将补丁编译并推送到选中的单个节点，验证无误后再回列表点「全量」发布到所有节点。"
        style="margin-bottom: 12px"
      />
      <el-table
        ref="grayNodeTableRef"
        v-loading="grayDialog.loading"
        :data="grayDialog.nodes"
        size="small"
        border
        highlight-current-row
        @current-change="onGrayNodeSelect"
      >
        <el-table-column prop="serverId" label="服务器ID" width="100" />
        <el-table-column prop="buildId" label="构建指纹" min-width="180" show-overflow-tooltip />
        <el-table-column prop="activePatchIds" label="已生效补丁" min-width="180" show-overflow-tooltip />
        <template #empty>{{ grayDialog.emptyTip }}</template>
      </el-table>
      <div v-if="grayDialog.serverId" class="header-tip" style="margin-top: 8px">已选节点：服务器ID={{ grayDialog.serverId }}</div>
      <template #footer>
        <el-button @click="grayDialog.visible = false">取消</el-button>
        <el-button type="primary" :loading="grayDialog.pushing" :disabled="!grayDialog.serverId" @click="confirmGray">确认灰度</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup name="GmHotfix">
import { UploadFilled } from '@element-plus/icons-vue'
import {
  uploadHotfix,
  grayHotfix,
  publishHotfix,
  revertHotfix,
  listHotfix,
  nodesHotfix,
  confirmHotfix,
  getHotfixDetail
} from '@/api/gm/hotfix'

const { proxy } = getCurrentInstance()

const uploadForm = ref({
  serverType: 'game',
  title: ''
})
const pendingFiles = ref([])
const pendingRows = ref([])
const uploadLoading = ref(false)

const nodesLoading = ref(false)
const nodeRows = ref([])
const nodesEmptyTip = ref('当前服务暂无在线节点')

const grayDialog = reactive({
  visible: false,
  loading: false,
  pushing: false,
  patch: null,
  nodes: [],
  serverId: null,
  emptyTip: '未发现该服务的在线节点'
})
const grayNodeTableRef = ref(null)

const listLoading = ref(false)
const patchList = ref([])
const total = ref(0)
const listQuery = ref({
  pageNum: 1,
  pageSize: 10,
  serverType: '',
  status: ''
})

const PACKAGE_RE = /^\s*package\s+([\w.]+)\s*;/m
const TYPE_RE = /^\s*(?:public\s+)?(?:abstract\s+|final\s+|sealed\s+|non-sealed\s+)*(?:class|interface|enum|record)\s+(\w+)/m

function parseFqcn(source) {
  const pkgMatch = source.match(PACKAGE_RE)
  const pkg = pkgMatch ? pkgMatch[1] : ''
  const typeMatch = source.match(TYPE_RE)
  if (!typeMatch) return null
  const simple = typeMatch[1]
  return pkg ? `${pkg}.${simple}` : simple
}

function formatSize(size) {
  if (size < 1024) return size + ' B'
  if (size < 1024 * 1024) return (size / 1024).toFixed(1) + ' KB'
  return (size / 1024 / 1024).toFixed(2) + ' MB'
}

function rebuildPendingRows() {
  pendingRows.value = pendingFiles.value.map(f => {
    let fqcn = '（待解析）'
    if (f.raw) {
      const reader = new FileReader()
      reader.onload = e => {
        const parsed = parseFqcn(e.target.result)
        const row = pendingRows.value.find(r => r.uid === f.uid)
        if (row && parsed) row.fqcn = parsed
      }
      reader.readAsText(f.raw)
    }
    return {
      uid: f.uid,
      name: f.name,
      sizeLabel: formatSize(f.size || 0),
      fqcn
    }
  })
}

function onFileChange(file, fileList) {
  pendingFiles.value = fileList
  rebuildPendingRows()
}

function onFileRemove(file, fileList) {
  pendingFiles.value = fileList
  rebuildPendingRows()
}

function removePending(uid) {
  pendingFiles.value = pendingFiles.value.filter(f => f.uid !== uid)
  rebuildPendingRows()
}

function handleUpload() {
  if (!pendingFiles.value.length) {
    proxy.$modal.msgWarning('请先选择 .java 文件')
    return
  }
  const formData = new FormData()
  pendingFiles.value.forEach(f => {
    if (f.raw) formData.append('files', f.raw)
  })
  formData.append('serverType', uploadForm.value.serverType)
  if (uploadForm.value.title) {
    formData.append('title', uploadForm.value.title)
  }
  uploadLoading.value = true
  uploadHotfix(formData).then(() => {
    proxy.$modal.msgSuccess('草稿已创建')
    pendingFiles.value = []
    pendingRows.value = []
    uploadForm.value.title = ''
    loadPatches()
  }).finally(() => {
    uploadLoading.value = false
  })
}

function onServerTypeChange() {
  loadNodes()
}

function loadNodes() {
  nodesLoading.value = true
  nodesHotfix(uploadForm.value.serverType).then(res => {
    const body = unwrapBody(res)
    nodeRows.value = parseNodeResults(body)
    nodesEmptyTip.value = body.message || '当前服务暂无在线节点'
  }).finally(() => {
    nodesLoading.value = false
  })
}

// 兼容两种响应形态：AjaxResult 包装（{code:200,data:{...}}）与 account 扁平 JSON（results 在顶层）；
// 后端跨代序列化事故兜底：data 若被序列化成 JsonNode 元信息（nodeType/object 等）视为无效响应
function unwrapBody(res) {
  const body = res && res.results ? res : ((res && res.data) || {})
  if (body.nodeType && body.object !== undefined) return {}
  return body
}

function parseNodeResults(res) {
  const data = unwrapBody(res)
  const results = data.results || {}
  const rows = []
  Object.keys(results).forEach(sid => {
    const n = results[sid] || {}
    const ids = n.activePatchIds || []
    rows.push({
      serverId: Number(sid),
      buildId: n.buildId || '',
      activePatchIds: Array.isArray(ids) ? ids.join(', ') : String(ids)
    })
  })
  rows.sort((a, b) => a.serverId - b.serverId)
  return rows
}

function loadPatches() {
  listLoading.value = true
  listHotfix(listQuery.value).then(res => {
    patchList.value = (res.rows || []).map(r => ({
      ...r,
      _grayLoading: false,
      _pubLoading: false,
      _revLoading: false,
      _confirmLoading: false,
      _detailLoading: false,
      _applyLogs: null,
      _lastError: ''
    }))
    total.value = res.total || 0
  }).finally(() => {
    listLoading.value = false
  })
}

function loadPatchDetail(row) {
  row._detailLoading = true
  getHotfixDetail(row.patchId).then(res => {
    row._applyLogs = (res.data || res).applyLogs || []
  }).finally(() => {
    row._detailLoading = false
  })
}

function statusTagType(status) {
  const map = {
    DRAFT: 'info',
    GRAY: 'warning',
    ACTIVE: 'success',
    PENDING_CONFIRM: 'danger',
    REVERTED: ''
  }
  return map[status] || 'info'
}

function statusLabel(status) {
  const map = {
    DRAFT: '草稿',
    GRAY: '灰度中',
    ACTIVE: '已生效',
    PENDING_CONFIRM: '待确认',
    REVERTED: '已撤销'
  }
  return map[status] || status
}

function showSteps(status) {
  return status !== 'REVERTED'
}

function stepActive(status) {
  if (status === 'DRAFT') return 0
  if (status === 'GRAY' || status === 'PENDING_CONFIRM') return 1
  return 3
}

function serverTypeLabel(serverType) {
  const map = {
    game: '游戏服',
    chat: '聊天服',
    gateway: '网关',
    account: '账号服'
  }
  return map[serverType] || serverType
}

function showPushError(row, err) {
  const data = err?.response?.data?.data || err?.data
  if (data?.diagnostics) {
    row._lastError = data.diagnostics
  } else if (data) {
    row._lastError = JSON.stringify(data, null, 2)
  } else {
    row._lastError = err?.message || String(err)
  }
}

function handleGray(row) {
  grayDialog.patch = row
  grayDialog.serverId = null
  grayDialog.nodes = []
  grayDialog.visible = true
  grayDialog.loading = true
  nodesHotfix(row.serverType).then(res => {
    grayDialog.nodes = parseNodeResults(res)
    grayDialog.emptyTip = unwrapBody(res).message || '未发现该服务的在线节点'
    if (grayDialog.nodes.length && grayNodeTableRef.value) {
      nextTick(() => grayNodeTableRef.value.setCurrentRow(grayDialog.nodes[0]))
    }
  }).finally(() => {
    grayDialog.loading = false
  })
}

function onGrayNodeSelect(row) {
  grayDialog.serverId = row ? row.serverId : null
}

function confirmGray() {
  const row = grayDialog.patch
  if (!row || !grayDialog.serverId) return
  grayDialog.pushing = true
  row._lastError = ''
  grayHotfix({ patchId: row.patchId, serverId: grayDialog.serverId }).then(res => {
    proxy.$modal.msgSuccess('灰度完成')
    if (res.data) row._lastError = res.data.diagnostics ? res.data.diagnostics : ''
    grayDialog.visible = false
    loadPatches()
    loadNodes()
  }).catch(err => {
    showPushError(row, err)
    proxy.$modal.msgError('灰度失败，点该行「展开日志」可查看失败详情')
  }).finally(() => {
    grayDialog.pushing = false
  })
}

function handlePublish(row) {
  proxy.$modal.confirm(`确认全量发布补丁 ${row.patchId}？`).then(() => {
    row._pubLoading = true
    row._lastError = ''
    return publishHotfix({ patchId: row.patchId })
  }).then(res => {
    proxy.$modal.msgSuccess('全量发布完成')
    if (res?.data?.diagnostics) row._lastError = res.data.diagnostics
    loadPatches()
    loadNodes()
  }).catch(err => {
    if (err !== 'cancel') showPushError(row, err)
  }).finally(() => {
    row._pubLoading = false
  })
}

function handleRevert(row) {
  proxy.$modal.confirm(`确认撤销补丁 ${row.patchId}？`).then(() => {
    row._revLoading = true
    return revertHotfix({ patchId: row.patchId, scope: 'all' })
  }).then(() => {
    proxy.$modal.msgSuccess('已撤销')
    loadPatches()
    loadNodes()
  }).finally(() => {
    row._revLoading = false
  })
}

function handleConfirm(row) {
  row._confirmLoading = true
  confirmHotfix({ patchId: row.patchId }).then(() => {
    proxy.$modal.msgSuccess('已确认')
    loadPatches()
  }).finally(() => {
    row._confirmLoading = false
  })
}

onMounted(() => {
  loadNodes()
  loadPatches()
})
</script>

<style scoped>
.header-tip {
  margin-left: 12px;
  font-size: 12px;
  color: #909399;
}

.gray-summary {
  display: flex;
  gap: 24px;
  margin-bottom: 12px;
  font-size: 13px;
  color: #606266;
}

.filter-form {
  margin-bottom: 8px;
}

.expand-box {
  padding: 8px 16px 16px;
}

.expand-title {
  font-size: 13px;
  font-weight: 600;
  margin-bottom: 8px;
}

.result-view {
  margin: 0;
  padding: 12px;
  background: #1e1e1e;
  color: #d4d4d4;
  border-radius: 4px;
  font-family: Consolas, Monaco, monospace;
  font-size: 13px;
  line-height: 1.5;
  max-height: 480px;
  overflow: auto;
  white-space: pre-wrap;
  word-break: break-all;
}
</style>
