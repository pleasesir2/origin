import request from '@/utils/request'

export function uploadHotfix(formData) {
  return request({
    url: '/gm/hotfix/upload',
    method: 'post',
    data: formData,
    headers: { 'Content-Type': 'multipart/form-data', repeatSubmit: false },
    timeout: 70000
  })
}

export function grayHotfix(data) {
  return request({
    url: '/gm/hotfix/gray',
    method: 'post',
    data,
    timeout: 75000
  })
}

export function publishHotfix(data) {
  return request({
    url: '/gm/hotfix/publish',
    method: 'post',
    data,
    timeout: 75000
  })
}

export function revertHotfix(data) {
  return request({
    url: '/gm/hotfix/revert',
    method: 'post',
    data,
    timeout: 75000
  })
}

export function listHotfix(query) {
  return request({
    url: '/gm/hotfix/list',
    method: 'get',
    params: query
  })
}

export function nodesHotfix(serverType) {
  return request({
    url: '/gm/hotfix/nodes',
    method: 'get',
    params: { serverType }
  })
}

export function confirmHotfix(data) {
  return request({
    url: '/gm/hotfix/confirm',
    method: 'post',
    data,
    timeout: 75000
  })
}

export function getHotfixDetail(patchId) {
  return request({
    url: '/gm/hotfix/' + patchId,
    method: 'get'
  })
}
