#!/usr/bin/env python3
"""
docs/refactor/49 §12.5：聊天键位 legacy → cell 迁移（运维机执行，不进项目依赖）
前置：cell 数与全部 chat 实例配置一致；停服后执行。
对账: 迁移后跑 SCAN chat:{c*}:ch:* 计数 == 迁移前 SCAN chat:ch:* 计数。
"""
import argparse, hashlib, sys, time

import redis

FNV_OFFSET, FNV_PRIME = 0x811c9dc5, 0x01000193


def fnv1a32(s: str) -> int:
    h = FNV_OFFSET
    for b in s.encode('utf-8'):
        h = ((h ^ b) * FNV_PRIME) & 0xFFFFFFFF
    return h


def cell_of(ck: str, cells: int) -> int:
    return (fnv1a32(ck) & 0x7FFFFFFF) & (cells - 1)


def slot_of(key: str) -> str:
    l, r = key.find('{'), key.find('}', key.find('{') + 1)
    return key[l + 1:r] if 0 <= l < r else ''


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--redis', default='redis://127.0.0.1:6379')
    ap.add_argument('--cells', type=int, required=True)
    ap.add_argument('--apply', action='store_true')
    a = ap.parse_args()
    if a.cells < 1 or a.cells > 1024 or (a.cells & (a.cells - 1)):
        sys.exit('cells 必须是 [1,1024] 内的 2 的幂')
    r = redis.Redis.from_url(a.redis)
    pipe = r.pipeline(transaction=False)
    moved = pending = 0
    batches = {}
    t0 = time.time()

    def emit(key, field, val, ttl):
        nonlocal pending
        slot = slot_of(key)
        p = batches.setdefault(slot, r.pipeline(transaction=False))
        p.hset(key, field, val)
        if ttl > 0:
            p.pexpire(key, ttl)
        pending += 1
        if pending >= 500:
            for q in batches.values():
                q.execute()
            batches.clear()
            pending = 0

    def scan_iter(pattern):
        return r.scan_iter(match=pattern, count=1000)

    # ---- 频道 meta ----
    for old in scan_iter('chat:ch:*:m'):
        old = old.decode()
        ck = old[len('chat:ch:'):-2]
        new = f"chat:{{c{cell_of(ck, a.cells)}}}:ch:{ck}:m"
        ttl = r.pttl(old)
        for f, v in r.hgetall(old).items():
            emit(new, f.decode(), v, ttl)
        if a.apply:
            r.delete(old)
        moved += 1
    # ---- 频道 stream ----
    for old in scan_iter('chat:ch:*:s'):
        old = old.decode()
        ck = old[len('chat:ch:'):-2]
        new = f"chat:{{c{cell_of(ck, a.cells)}}}:ch:{ck}:s"
        if a.apply:
            r.rename(old, new)
        moved += 1
    # ---- idem / arch / rebuild ----
    for old in scan_iter('chat:idem:*:*'):
        old = old.decode()
        parts = old.split(':')
        role_id, cid = parts[2], ':'.join(parts[3:])
        new = f"chat:{{c{cell_of('u:' + role_id, a.cells)}}}:idem:{role_id}:{cid}"
        if a.apply:
            ttl = r.pttl(old)
            pipe.set(new, r.get(old))
            if ttl > 0:
                pipe.pexpire(new, ttl)
            pipe.delete(old)
        moved += 1
    old_arch = 'chat:arch'
    if r.exists(old_arch):
        if a.apply:
            entries = r.xrange(old_arch)
            by_cell = {}
            for eid, fields in entries:
                ck = fields.get(b'ck', b'').decode()
                cell = cell_of(ck, a.cells) if ck else 0
                by_cell.setdefault(cell, []).append((eid, fields))
            for cell, items in by_cell.items():
                new_key = f'chat:{{c{cell}}}:arch'
                for eid, fields in items:
                    r.xadd(new_key, {k.decode(): v for k, v in fields.items()}, id=eid.decode())
            r.delete(old_arch)
        moved += 1
    for old in scan_iter('chat:rebuild:*'):
        old = old.decode()
        ck = old[len('chat:rebuild:'):]
        new = f"chat:{{c{cell_of(ck, a.cells)}}}:rebuild:{ck}"
        if a.apply:
            ttl = r.pttl(old)
            pipe.set(new, r.get(old))
            if ttl > 0:
                pipe.pexpire(new, ttl)
            pipe.delete(old)
        moved += 1
    # ---- 用户域 key（fnv32(roleId) 分组）----
    for pat, tmpl in [
            ('chat:mute:*', 'chat:{{u:{}}}:mute'),
            ('chat:plist:*', 'chat:{{u:{}}}:plist'),
            ('chat:blk:*', 'chat:{{u:{}}}:blk'),
            ('chat:rate:*:*', None)]:
        for old in scan_iter(pat):
            old = old.decode()
            parts = old.split(':')
            role_id = parts[2]
            new = (f"chat:{{u:{role_id}}}:rate:{parts[3]}" if tmpl is None
                   else tmpl.format(role_id))
            if a.apply:
                ttl = r.pttl(old)
                t = r.type(old).decode()
                if t == 'string':
                    pipe.set(new, r.get(old))
                elif t == 'hash':
                    pipe.hset(new, mapping={k.decode(): v for k, v in r.hgetall(old).items()})
                elif t == 'zset':
                    pipe.zadd(new, {m.decode(): s for m, s in r.zrange(old, 0, -1, withscores=True)})
                if ttl > 0:
                    pipe.pexpire(new, ttl)
                pipe.delete(old)
            moved += 1
    for p in batches.values():
        p.execute()
    pipe.execute()
    print(f'moved={moved}, elapsed={time.time() - t0:.1f}s, applied={a.apply}')
    if a.apply:
        r.set('chat:cfg:cell-count', str(a.cells))   # 指纹（§12.1 启动期校验锚点）


if __name__ == '__main__':
    main()
