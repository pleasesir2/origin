<template>
  <div class="app-container home">
    <el-row :gutter="20">
      <el-col :sm="24" :lg="14" style="padding-left: 20px">
        <div class="welcome-banner">
          <h1>Playmore 游戏管理后台</h1>
          <p class="subtitle">基于 RuoYi 框架打造的游戏运营管理平台</p>
        </div>
        <p>
          Playmore 游戏管理后台是 Playmore 游戏服务器的配套管理工具，
          依托于 RuoYi 框架实现，提供玩家管理、游戏配置、数据监控、运营分析等核心功能。
        </p>
        <p>
          <b>当前版本:</b> <el-tag type="success" size="small">v{{ version }}</el-tag>
        </p>
        <div class="feature-cards">
          <el-row :gutter="16">
            <el-col :span="8">
              <el-card shadow="hover" class="feature-card">
                <div class="feature-icon">👥</div>
                <div class="feature-title">玩家管理</div>
                <div class="feature-desc">查询、封禁、数据调整</div>
              </el-card>
            </el-col>
            <el-col :span="8">
              <el-card shadow="hover" class="feature-card">
                <div class="feature-icon">⚙️</div>
                <div class="feature-title">游戏配置</div>
                <div class="feature-desc">参数热更、动态调整</div>
              </el-card>
            </el-col>
            <el-col :span="8">
              <el-card shadow="hover" class="feature-card">
                <div class="feature-icon">📊</div>
                <div class="feature-title">数据监控</div>
                <div class="feature-desc">服务状态、性能指标</div>
              </el-card>
            </el-col>
          </el-row>
        </div>
      </el-col>
      <el-col :sm="24" :lg="10" style="padding-left: 20px">
        <el-card class="tech-card">
          <template v-slot:header>
            <span>技术架构</span>
          </template>
          <el-row>
            <el-col :span="12">
              <h4>后端</h4>
              <ul>
                <li>Vert.x + Actor 模型</li>
                <li>gRPC + etcd 服务发现</li>
                <li>MongoDB 数据持久化</li>
                <li>虚拟线程高并发</li>
                <li>Groovy 热更新脚本</li>
              </ul>
            </el-col>
            <el-col :span="12">
              <h4>管理后台</h4>
              <ul>
                <li>SpringBoot</li>
                <li>Spring Security</li>
                <li>Vue 3 + Element Plus</li>
                <li>MyBatis</li>
                <li>Prometheus 监控</li>
              </ul>
            </el-col>
          </el-row>
        </el-card>
        <el-card class="tech-card" style="margin-top: 16px">
          <template v-slot:header>
            <span>快速入口</span>
          </template>
          <div class="quick-links">
            <el-button type="primary" plain icon="User" @click="$router.push('/system/user')">用户管理</el-button>
            <el-button type="success" plain icon="Monitor" @click="$router.push('/monitor/server')">服务监控</el-button>
            <el-button type="warning" plain icon="Setting" @click="$router.push('/system/config')">参数设置</el-button>
          </div>
        </el-card>
      </el-col>
    </el-row>
  </div>
</template>

<script setup name="Index">
const version = ref('1.0.0')
</script>

<style scoped lang="scss">
.home {
  font-family: "open sans", "Helvetica Neue", Helvetica, Arial, sans-serif;
  font-size: 13px;
  color: #676a6c;
  overflow-x: hidden;
  padding-top: 20px;

  .welcome-banner {
    margin-bottom: 20px;

    h1 {
      font-size: 32px;
      font-weight: 600;
      color: #303133;
      margin: 0;
      background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
      -webkit-background-clip: text;
      -webkit-text-fill-color: transparent;
      background-clip: text;
    }

    .subtitle {
      font-size: 16px;
      color: #909399;
      margin-top: 8px;
    }
  }

  p {
    margin-top: 10px;
    line-height: 1.8;

    b {
      font-weight: 700;
    }
  }

  ul {
    padding: 0;
    margin: 0;
    list-style-type: none;

    li {
      padding: 3px 0;
      font-size: 13px;
    }
  }

  h4 {
    margin-top: 0;
    font-weight: 600;
  }

  .feature-cards {
    margin-top: 24px;

    .feature-card {
      text-align: center;
      cursor: pointer;
      transition: transform 0.3s;

      &:hover {
        transform: translateY(-4px);
      }

      .feature-icon {
        font-size: 36px;
        margin-bottom: 8px;
      }

      .feature-title {
        font-size: 15px;
        font-weight: 600;
        color: #303133;
      }

      .feature-desc {
        font-size: 12px;
        color: #909399;
        margin-top: 4px;
      }
    }
  }

  .tech-card {
    .quick-links {
      display: flex;
      flex-wrap: wrap;
      gap: 8px;
    }
  }
}
</style>
