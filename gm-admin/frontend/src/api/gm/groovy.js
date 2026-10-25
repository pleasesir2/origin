import request from '@/utils/request'

// 执行 Groovy 脚本（转发 account 服 /groovy/execute）
export function executeGroovy(data) {
  return request({
    url: '/gm/groovy/execute',
    method: 'post',
    data,
    timeout: 45000
  })
}
