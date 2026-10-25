import request from '@/utils/request'

// 私聊黑名单管理（转发 account 服 /chat-block/*，docs/refactor/45）

// 查询玩家黑名单列表
export function listBlock(data) {
  return request({
    url: '/gm/chatBlock/list',
    method: 'post',
    data
  })
}

// GM 强制拉黑
export function addBlock(data) {
  return request({
    url: '/gm/chatBlock/add',
    method: 'post',
    data
  })
}

// GM 强制解除
export function removeBlock(data) {
  return request({
    url: '/gm/chatBlock/remove',
    method: 'post',
    data
  })
}

// GM 清空玩家黑名单
export function clearBlock(data) {
  return request({
    url: '/gm/chatBlock/clear',
    method: 'post',
    data
  })
}
