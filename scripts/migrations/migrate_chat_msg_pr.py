#!/usr/bin/env python3
"""
chat_msg 私聊参与者字段（pr）回填迁移 v2（docs/refactor/50 §6）。

v1（docs/refactor/49 二轮评审 P1）的缺陷（doc/50 §2.3，均为发布阻断）：
  - 文档与 --resume-from 宣称 ObjectId 断点，但生产归档（ChatArchiveActor）写入的
    _id 是 uid（Java long，BSON int64）——ObjectId(resume_id) 会与真实主键类型错位；
  - dry-run 每条记录无条件构造并保留 UpdateOne，空间复杂度 O(N)；
  - failed > 0 仍写 chat_migration_meta version=1 完成标记；
  - bulk 降级重试依赖 PyMongo 私有字段 _filter/_doc/_upsert。

v2 语义（doc/50 §6，全部为强制不变量）：
  - 主键契约：chat_msg._id 为 BSON int64；--resume-from 与进度文件均为十进制 int64
    （范围 [1, 2^63-1]），查询边界用 bson.int64.Int64 显式构造；
  - 常量内存：dry-run 空间 O(1)（不创建任何 UpdateOne），apply 空间 O(batchSize)；
  - 进度文件 v2 = JSON（schema/migration/idType/lastCommittedId/updatedAt），
    原子落盘（tmp + fsync + os.replace）；兼容读取旧版纯十进制；24 位 ObjectId
    十六进制明确失败并提示人工核对，不静默转换；dry-run 不写 apply 进度；
  - 只记录「整个批次已成功」的 lastCommittedId；bulk 失败可逐条幂等重试，
    但只要有失败立即停止向后推进，进度保留上一个成功批次；
  - malformed（非法 _id / 非法 ck）> 0 默认视为未完成并返回非 0，
    显式 --allow-malformed 才放行并把数量写入完成标记；
  - 只有「游标耗尽 + failed=0 + malformed=0（或显式允许）」才写
    chat_migration_meta version=2；完成后删除 apply progress；失败日志保留审计。

用法:
  python migrate_chat_msg_pr.py --mongo mongodb://127.0.0.1:27017 --db playmore_chat   # dry-run
  python migrate_chat_msg_pr.py --mongo ... --db ... --apply [--batch 500] [--sleep-ms 50]
  python migrate_chat_msg_pr.py --mongo ... --db ... --apply --resume-from 731234567890123456
"""
import argparse
import json
import os
import re
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone

from bson.int64 import Int64
from pymongo import MongoClient, UpdateOne

PM = re.compile(r'^pm:(\d+)-(\d+)$')
OBJECTID_HEX = re.compile(r'^[0-9a-f]{24}$')
PROGRESS_FILE = '.migrate_chat_msg_pr.progress'
FAILED_LOG = '.migrate_chat_msg_pr.failed.log'
MIGRATION_ID = 'chat_msg_pr'
MIGRATION_VERSION = 2
MAX_INT64 = 2 ** 63 - 1


# ==================== 主键契约（doc/50 §6.1） ====================

def validate_long_id(v):
    """_id 必须是 BSON int64 语义的整数（PyMongo 读回为 Python int/Int64）；
    ObjectId/字符串/float/bool 一律拒绝。"""
    return isinstance(v, int) and not isinstance(v, bool) and 1 <= v <= MAX_INT64


def parse_resume(value):
    """解析断点值为十进制 int64。旧版 24 位 ObjectId 十六进制 → 明确失败（doc/50 §6.2-4）。"""
    v = (value or '').strip()
    if not v:
        return None
    if OBJECTID_HEX.match(v):
        raise SystemExit(
            f'[error] 断点值 "{v}" 是 24 位 ObjectId 十六进制，与 chat_msg._id 的 '
            f'BSON int64 契约不匹配；请人工核对该值对应的 long _id 后以十进制重新传入。')
    try:
        n = int(v, 10)
    except ValueError:
        raise SystemExit(f'[error] 断点值 "{v}" 不是十进制整数（主键契约为 BSON int64）。')
    if not (1 <= n <= MAX_INT64):
        raise SystemExit(f'[error] 断点值 {n} 超出 [1, {MAX_INT64}] 范围。')
    return n


def build_query(resume_id):
    """扫描条件：私聊且缺 pr；resume 时数值 $gt 边界用 Int64 显式构造（doc/50 §6.1）。"""
    query = {'ck': {'$regex': '^pm:'}, 'pr': {'$exists': False}}
    if resume_id is not None:
        query['_id'] = {'$gt': Int64(resume_id)}
    return query


# ==================== 进度文件 v2（doc/50 §6.2） ====================

def save_progress(last_id, path=None):
    """只记录「整批已成功」的 lastCommittedId；tmp + fsync + os.replace 原子落盘。"""
    if path is None:
        path = PROGRESS_FILE   # 运行时解析模块常量（测试可整体替换）
    payload = {
        'schema': 2,
        'migration': MIGRATION_ID,
        'idType': 'int64',
        'lastCommittedId': last_id,
        'updatedAt': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
    }
    tmp = path + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(payload, f, ensure_ascii=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def load_progress(path=None):
    """读取进度：v2 JSON 或旧版纯十进制（兼容）；24 位 hex 明确失败。"""
    if path is None:
        path = PROGRESS_FILE   # 运行时解析模块常量（测试可整体替换）
    if not os.path.exists(path):
        return None
    with open(path, encoding='utf-8') as f:
        raw = f.read().strip()
    if not raw:
        return None
    if raw.startswith('{'):
        data = json.loads(raw)
        if data.get('schema') != 2 or data.get('idType') != 'int64':
            raise SystemExit(f'[error] 进度文件 schema 不受支持: {raw[:100]}')
        return parse_resume(str(data.get('lastCommittedId', '')))
    return parse_resume(raw)


# ==================== 回填操作构造（doc/50 §6.3 / §6.4） ====================

def parse_pm(ck):
    """解析 pm:{lo}-{hi}；非法返回 None（dry-run 也只走这里，不构造 UpdateOne）。"""
    m = PM.match(ck or '')
    if not m:
        return None
    return int(m.group(1)), int(m.group(2))


@dataclass
class Pending:
    """批量在途条目：同时保存 id / filter / update / 官方 UpdateOne 对象。
    bulk 降级逐条重试直接用 filter/update，不触碰 PyMongo 私有字段（doc/50 §6.4）。"""
    doc_id: int
    filter: dict
    update: dict
    op: UpdateOne


def make_pending(doc_id, pair):
    filt = {'_id': doc_id}
    upd = {'$set': {'pr': [pair[0], pair[1]]}}
    return Pending(doc_id, filt, upd, UpdateOne(filt, upd))


def log_line(obj):
    """失败/脏数据流式追加日志，不驻留内存。"""
    with open(FAILED_LOG, 'a', encoding='utf-8') as f:
        f.write(json.dumps(obj, ensure_ascii=False, default=str) + '\n')


def flush(col, pending):
    """bulk 落库；bulk 失败降级逐条幂等重试（$set pr 天然幂等）。
    返回失败条数（>0 = 本批未完全成功，调用方必须停止推进）。"""
    try:
        col.bulk_write([p.op for p in pending], ordered=False)
        return 0
    except Exception as e:  # BulkWriteError 等
        lost = 0
        for p in pending:
            try:
                col.update_one(p.filter, p.update, upsert=False)
            except Exception as ie:
                lost += 1
                log_line({'id': p.doc_id, 'stage': 'retry', 'error': str(ie)})
        print(f'[warn] bulk_write 失败降级逐条重试: {e}; lost={lost}', file=sys.stderr)
        return lost


# ==================== 主流程（可注入 fake collection 测试，doc/50 §6.6） ====================

def run(args, col, meta_col):
    """执行迁移。返回进程退出码（0 = 成功 / dry-run 干净）。"""
    if args.batch <= 0:
        raise SystemExit('[error] --batch 必须大于 0')
    if args.sleep_ms < 0:
        raise SystemExit('[error] --sleep-ms 不能为负')

    # ---- 断点：显式参数优先，进度文件其次；冲突以显式参数为准并告警（doc/50 §6.5）----
    file_resume = load_progress()
    if args.resume_from:
        resume_id = parse_resume(args.resume_from)
        if file_resume is not None and file_resume != resume_id:
            print(f'[warn] 显式 --resume-from={resume_id} 与进度文件 lastCommittedId='
                  f'{file_resume} 冲突，以显式参数为准', file=sys.stderr)
    else:
        resume_id = file_resume
        if resume_id is not None:
            print(f'[resume] 从进度文件 _id > {resume_id} 续跑')

    # ---- _id 类型抽样预检（doc/50 §6.5）：ObjectId / 混合类型 → 中止 ----
    for doc in col.find({'ck': {'$regex': '^pm:'}}, {'_id': 1}).limit(20):
        if not validate_long_id(doc['_id']):
            raise SystemExit(f'[error] 预检失败：chat_msg._id 存在非 int64 类型'
                             f'（样本 {doc["_id"]!r}, 类型 {type(doc["_id"]).__name__}）；中止，请人工核对')

    if args.apply:
        print(f'[apply] 目标确认：db={args.db} col=chat_msg meta=chat_migration_meta '
              f'batch={args.batch} sleep_ms={args.sleep_ms} resume={resume_id}')

    scanned = malformed = failed = would_update = 0
    last_id = None
    aborted = False
    pending = []
    cursor = col.find(build_query(resume_id), {'_id': 1, 'ck': 1}).sort('_id', 1).batch_size(1000)
    for doc in cursor:
        scanned += 1
        doc_id = doc['_id']
        last_id = doc_id
        if not validate_long_id(doc_id):
            malformed += 1
            log_line({'id': doc_id, 'stage': 'scan', 'reason': 'bad_id_type'})
            continue
        pair = parse_pm(doc.get('ck', ''))
        if pair is None:
            malformed += 1
            log_line({'id': doc_id, 'stage': 'scan', 'reason': 'bad_ck', 'ck': doc.get('ck', '')})
            continue
        if not args.apply:
            would_update += 1          # dry-run：到此为止，不构造 UpdateOne（O(1) 内存）
            continue
        pending.append(make_pending(doc_id, pair))
        if len(pending) >= args.batch:
            lost = flush(col, pending)
            if lost:
                failed += lost
                aborted = True         # 失败即停：进度保留上一个成功批次（doc/50 §6.4）
                break
            save_progress(pending[-1].doc_id)
            pending.clear()
            if args.sleep_ms > 0:
                time.sleep(args.sleep_ms / 1000.0)
    if not aborted and args.apply and pending:
        lost = flush(col, pending)
        if lost:
            failed += lost
            aborted = True
        else:
            save_progress(pending[-1].doc_id)
            pending.clear()

    # ---- 完成标记：游标耗尽 + failed=0 + malformed 清零（或显式允许）才写（doc/50 §6.4）----
    completed = args.apply and not aborted and failed == 0 and (malformed == 0 or args.allow_malformed)
    if completed:
        meta_col.update_one(
            {'_id': MIGRATION_ID},
            {'$set': {'version': MIGRATION_VERSION,
                      'doneAt': datetime.now(timezone.utc),
                      'scanned': scanned,
                      'malformed': malformed,
                      'allowMalformed': args.allow_malformed,
                      'failed': 0}},
            upsert=True)
        if os.path.exists(PROGRESS_FILE):
            os.remove(PROGRESS_FILE)

    print(json.dumps({'applied': args.apply, 'scanned': scanned,
                      'would_update': would_update, 'malformed_ck': malformed,
                      'failed': failed, 'aborted': aborted, 'completed': completed,
                      'last_id': last_id}, ensure_ascii=False))
    # 退出码：有失败 / 中止 / 未放行的 malformed 均为非 0（视为未完成）
    return 1 if (failed > 0 or aborted or (malformed > 0 and not args.allow_malformed)) else 0


def parse_args(argv):
    ap = argparse.ArgumentParser()
    ap.add_argument('--mongo', required=True)
    ap.add_argument('--db', required=True)
    ap.add_argument('--apply', action='store_true', help='真正写入（默认 dry-run 只统计）')
    ap.add_argument('--batch', type=int, default=500)
    ap.add_argument('--sleep-ms', type=int, default=0, help='批次间隔限速（毫秒）')
    ap.add_argument('--resume-from', default='',
                    help='断点续跑起点（十进制 int64，与 chat_msg._id 的 BSON int64 契约一致）')
    ap.add_argument('--allow-malformed', action='store_true',
                    help='显式放行脏数据（非法 _id / 非法 ck），数量会写入完成标记')
    return ap.parse_args(argv)


def main(argv=None) -> int:
    args = parse_args(argv)
    client = MongoClient(args.mongo)
    db = client[args.db]
    return run(args, db['chat_msg'], db['chat_migration_meta'])


if __name__ == '__main__':
    sys.exit(main())
