<template>
  <div class="app-container">
    <el-card shadow="never" class="mb12">
      <template #header>
        <span class="card-title">Groovy 脚本执行</span>
        <span class="card-tip">经 account 服转发，RPC 分发到 game / chat 节点执行（HMAC 签名）</span>
      </template>

      <el-form ref="formRef" :model="form" :rules="rules" label-width="110px">
        <el-row :gutter="16">
          <el-col :span="6">
            <el-form-item label="目标服务" prop="serverType">
              <el-select v-model="form.serverType" style="width: 100%">
                <el-option label="game" value="game" />
                <el-option label="chat" value="chat" />
              </el-select>
            </el-form-item>
          </el-col>
          <el-col :span="6">
            <el-form-item label="分发范围" prop="scope">
              <el-select v-model="form.scope" style="width: 100%">
                <el-option label="单节点（one）" value="one" />
                <el-option label="全节点（all）" value="all" />
              </el-select>
            </el-form-item>
          </el-col>
          <el-col :span="6">
            <el-form-item label="节点 serverId">
              <el-input-number
                v-model="form.serverId"
                :min="0"
                :disabled="form.scope !== 'one'"
                controls-position="right"
                placeholder="scope=one 定向时填写"
                style="width: 100%"
              />
            </el-form-item>
          </el-col>
          <el-col :span="6">
            <el-form-item label="脚本来源">
              <el-radio-group v-model="sourceMode">
                <el-radio-button value="content">源码</el-radio-button>
                <el-radio-button value="path">本地文件</el-radio-button>
              </el-radio-group>
            </el-form-item>
          </el-col>
        </el-row>

        <el-row :gutter="16">
          <el-col :span="12">
            <el-form-item label="方法名" prop="methodName">
              <el-input v-model="form.methodName" placeholder="要执行的方法名" clearable />
            </el-form-item>
          </el-col>
          <el-col :span="12">
            <el-form-item label="入参 inputs">
              <el-input v-model="form.inputs" placeholder="方法入参（空格分隔，可为空）" clearable />
            </el-form-item>
          </el-col>
        </el-row>

        <el-form-item v-if="sourceMode === 'path'" label="脚本路径" prop="groovyPath">
          <el-input v-model="form.groovyPath" placeholder="目标节点上的脚本路径/名称" clearable />
        </el-form-item>

        <el-form-item v-if="sourceMode === 'content'" label="脚本源码" prop="scriptContent">
          <el-input
            v-model="form.scriptContent"
            type="textarea"
            :rows="12"
            class="script-editor"
            placeholder="Groovy 脚本源码（编译后执行，优先于本地文件）"
          />
        </el-form-item>

        <el-form-item>
          <el-button type="primary" :loading="executing" @click="handleExecute">
            <el-icon class="mr4"><CaretRight /></el-icon>执行
          </el-button>
          <el-button @click="handleReset">重置</el-button>
        </el-form-item>
      </el-form>
    </el-card>

    <el-card v-if="resultText" shadow="never">
      <template #header>
        <span class="card-title">执行结果</span>
      </template>
      <pre class="result-view">{{ resultText }}</pre>
    </el-card>
  </div>
</template>

<script setup name="GmGroovy">
import { CaretRight } from '@element-plus/icons-vue'
import { executeGroovy } from '@/api/gm/groovy'

const { proxy } = getCurrentInstance()

const formRef = ref(null)
const executing = ref(false)
const resultText = ref('')
const sourceMode = ref('content')

const form = ref({
  serverType: 'game',
  scope: 'one',
  serverId: undefined,
  groovyPath: '',
  scriptContent: '',
  methodName: '',
  inputs: ''
})

const rules = {
  serverType: [{ required: true, message: '请选择目标服务', trigger: 'change' }],
  scope: [{ required: true, message: '请选择分发范围', trigger: 'change' }],
  methodName: [{ required: true, message: '请输入方法名', trigger: 'blur' }],
  scriptContent: [{
    validator: (rule, value, callback) => {
      if (sourceMode.value === 'content' && !value.trim()) {
        callback(new Error('源码模式下脚本源码不能为空'))
      } else {
        callback()
      }
    },
    trigger: 'blur'
  }],
  groovyPath: [{
    validator: (rule, value, callback) => {
      if (sourceMode.value === 'path' && !value.trim()) {
        callback(new Error('本地文件模式下脚本路径不能为空'))
      } else {
        callback()
      }
    },
    trigger: 'blur'
  }]
}

function handleExecute() {
  formRef.value.validate(valid => {
    if (!valid) return
    executing.value = true
    resultText.value = ''
    const data = {
      serverType: form.value.serverType,
      scope: form.value.scope,
      methodName: form.value.methodName,
      inputs: form.value.inputs
    }
    if (form.value.scope === 'one' && form.value.serverId !== undefined && form.value.serverId !== null) {
      data.serverId = form.value.serverId
    }
    if (sourceMode.value === 'content') {
      data.scriptContent = form.value.scriptContent
    } else {
      data.groovyPath = form.value.groovyPath
    }
    executeGroovy(data).then(res => {
      proxy.$modal.msgSuccess('执行完成')
      resultText.value = formatResult(res.data)
    }).catch(err => {
      resultText.value = err && err.message ? err.message : String(err)
    }).finally(() => {
      executing.value = false
    })
  })
}

function formatResult(data) {
  if (data === undefined || data === null || data === '') {
    return '（无返回内容）'
  }
  if (typeof data === 'string') {
    return data
  }
  try {
    return JSON.stringify(data, null, 2)
  } catch (e) {
    return String(data)
  }
}

function handleReset() {
  formRef.value.resetFields()
  form.value.serverId = undefined
  form.value.scriptContent = ''
  form.value.groovyPath = ''
  form.value.inputs = ''
  resultText.value = ''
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

.script-editor :deep(.el-textarea__inner) {
  font-family: Consolas, Monaco, monospace;
  font-size: 13px;
  line-height: 1.5;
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
