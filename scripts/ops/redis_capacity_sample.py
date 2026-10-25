#!/usr/bin/env python3
"""
Redis 容量只读采样工具（doc/50 §11.3 / R2 发布门禁输入）。

原则（doc/50 §11.3 全部强制）：
  - 只读：默认零写入；生成测试 key 必须显式 --apply + 隔离 namespace；
  - 生产采样只 SCAN，绝不 KEYS *；
  - 按 Stream/Hash/ZSET/String 分桶采集 MEMORY USAGE key SAMPLES 5 + XLEN/HLEN/ZCARD/PTTL；
  - 输出机器可读 JSON（含配置快照、Git commit、Redis 版本、采样时间）；
  - 每类 key 给 P50/P95/P99 bytes，不只给平均值；
  - 不用 ck/roleId 做任何输出维度（防高基数）。

用法:
  python redis_capacity_sample.py --redis redis://127.0.0.1:6379 --out capacity.json
  python redis_capacity_sample.py --redis redis://... --pattern "chat:*" --limit 20000 --out cap.json
"""
import argparse
import datetime
import json
import re
import subprocess
import sys

try:
    import redis  # redis-py
except ImportError as _e:  # pragma: no cover
    raise SystemExit(f'[error] 缺少 redis-py（pip install redis）: {_e}') from _e

# chat key 模式 → 类型/测量维度（与 ChatKeys 布局对应；pattern 兜底计数 unknown）
KEY_KINDS = [
    (re.compile(r':ch:[^:]+:s$'), 'stream_hot'),
    (re.compile(r':arch$'), 'stream_archive'),
    (re.compile(r':ch:[^:]+:m$'), 'hash_meta'),
    (re.compile(r':plist$'), 'zset_plist'),
    (re.compile(r':blk$'), 'hash_block'),
    (re.compile(r':idem:'), 'string_idem'),
    (re.compile(r':rate:'), 'string_rate'),
    (re.compile(r':mute$'), 'string_mute'),
    (re.compile(r':hotrebuild:'), 'string_lock'),
    (re.compile(r':hotempty:'), 'string_empty_mark'),
]

TYPE_MEASURE = {
    'stream': lambda r, k: ('entries', r.xlen(k)),
    'hash': lambda r, k: ('fields', r.hlen(k)),
    'zset': lambda r, k: ('members', r.zcard(k)),
    'string': lambda r, k: ('bytes', len(r.get(k) or b'')),
}


def classify(key):
    for pattern, kind in KEY_KINDS:
        if pattern.search(key):
            return kind
    return 'unknown'


def percentile(sorted_vals, p):
    if not sorted_vals:
        return 0
    idx = min(len(sorted_vals) - 1, max(0, round(p / 100.0 * len(sorted_vals)) - 1))
    return sorted_vals[idx]


def sample(args):
    client = redis.Redis.from_url(args.redis, decode_responses=False)
    info = client.info('server')
    memory = client.info('memory')

    buckets = {}
    scanned = 0
    cursor = 0
    while True:
        cursor, keys = client.scan(cursor=cursor, match=args.pattern, count=1000)
        for key in keys:
            scanned += 1
            if scanned > args.limit:
                break
            ktype = client.type(key).decode()
            kind = classify(key.decode('utf-8', 'replace'))
            bucket = buckets.setdefault(kind, {'count': 0, 'bytes': [], 'unit_counts': [], 'ttl': []})
            bucket['count'] += 1
            try:
                bucket['bytes'].append(client.memory_usage(key, samples=5) or 0)
            except redis.ResponseError:
                bucket['bytes'].append(0)
            try:
                unit, cnt = TYPE_MEASURE[ktype](client, key)
                bucket['unit_counts'].append(cnt)
            except Exception:
                pass
            try:
                pttl = client.pttl(key)
                if pttl is not None and pttl >= 0:
                    bucket['ttl'].append(pttl)
            except Exception:
                pass
        if cursor == 0 or scanned > args.limit:
            break

    out = {
        'sampledAt': datetime.datetime.now(datetime.timezone.utc).isoformat(),
        'gitCommit': git_commit(),
        'redisVersion': info.get('redis_version'),
        'endpoint': args.redis,
        'pattern': args.pattern,
        'scanned': scanned,
        'memory': {
            'used_memory': memory.get('used_memory'),
            'used_memory_rss': memory.get('used_memory_rss'),
            'mem_fragmentation_ratio': memory.get('mem_fragmentation_ratio'),
            'maxmemory': memory.get('maxmemory'),
            'maxmemory_policy': memory.get('maxmemory_policy'),
        },
        'buckets': {},
    }
    for kind, b in sorted(buckets.items()):
        bs = sorted(b['bytes'])
        out['buckets'][kind] = {
            'count': b['count'],
            'bytes_p50': percentile(bs, 50),
            'bytes_p95': percentile(bs, 95),
            'bytes_p99': percentile(bs, 99),
            'bytes_total': sum(bs),
            'entries_p50': percentile(sorted(b['unit_counts']), 50),
            'entries_p99': percentile(sorted(b['unit_counts']), 99),
            'ttl_ms_p50': percentile(sorted(b['ttl']), 50),
        }
    return out


def git_commit():
    try:
        return subprocess.run(['git', 'rev-parse', '--short', 'HEAD'],
                              capture_output=True, text=True, timeout=5).stdout.strip()
    except Exception:
        return 'unknown'


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument('--redis', required=True, help='redis://host:port[/db]')
    ap.add_argument('--pattern', default='chat:*', help='SCAN match 模式（只读）')
    ap.add_argument('--limit', type=int, default=20000, help='最多采样 key 数')
    ap.add_argument('--out', default='capacity_sample.json', help='输出 JSON 文件')
    args = ap.parse_args(argv)
    result = sample(args)
    with open(args.out, 'w', encoding='utf-8') as f:
        json.dump(result, f, ensure_ascii=False, indent=2)
    print(json.dumps({'out': args.out, 'scanned': result['scanned'],
                      'kinds': list(result['buckets'].keys())}, ensure_ascii=False))
    return 0


if __name__ == '__main__':
    sys.exit(main())
