#!/usr/bin/env python3
"""migrate_chat_msg_pr.py v2 单元测试（doc/50 §6.6 用例矩阵，标准库 unittest + fake collection）。

运行: python -m unittest test_migrate_chat_msg_pr -v
（在 scripts/migrations 目录下执行；依赖 pymongo/bson 已随项目环境安装）
"""
import json
import os
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

try:
    import migrate_chat_msg_pr as mig  # noqa: E402
    from pymongo import UpdateOne  # noqa: E402  （被测模块依赖 pymongo/bson）
except ImportError as _e:  # pragma: no cover - 环境缺依赖时整组跳过而非误报
    raise unittest.SkipTest(f'pymongo/bson 不可用，跳过迁移脚本测试: {_e}') from _e


def ns(apply=False, batch=500, sleep_ms=0, resume_from='', allow_malformed=False, db='testdb'):
    """args 替身（argparse.Namespace 等价）。"""
    return type('A', (), {'apply': apply, 'batch': batch, 'sleep_ms': sleep_ms,
                          'resume_from': resume_from, 'allow_malformed': allow_malformed,
                          'db': db})()


class FakeCursor:
    def __init__(self, docs):
        self.docs = docs

    def sort(self, *a, **k):
        self.docs = sorted(self.docs, key=lambda d: d['_id'])
        return self

    def batch_size(self, n):
        return self

    def limit(self, n):
        self.docs = self.docs[:n]
        return self

    def __iter__(self):
        return iter(self.docs)


class FakeCol:
    """支持迁移用到的 find 子集（ck regex / pr $exists / _id $gt）与 bulk_write/update_one。"""

    def __init__(self, docs, fail_bulk_on_call=None, fail_update_ids=()):
        self.docs = [dict(d) for d in docs]
        self.fail_bulk_on_call = fail_bulk_on_call
        self.fail_update_ids = set(fail_update_ids)
        self.bulk_calls = []
        self.update_calls = []
        self.bulk_call_count = 0

    def _match(self, d, query):
        if not str(d.get('ck', '')).startswith('pm:'):
            return False
        if 'pr' in d:
            return False
        gt = query.get('_id', {}).get('$gt')
        if gt is not None and d['_id'] <= gt:
            return False
        return True

    def find(self, query, projection):
        return FakeCursor([d for d in self.docs if self._match(d, query)])

    def bulk_write(self, ops, ordered=False):
        self.bulk_call_count += 1
        self.bulk_calls.append(list(ops))
        if self.fail_bulk_on_call == self.bulk_call_count:
            raise RuntimeError('fake bulk failure')

    def update_one(self, filt, upd, upsert=False):
        if filt.get('_id') in self.fail_update_ids:
            raise RuntimeError('fake update failure')
        self.update_calls.append((dict(filt), json.loads(json.dumps(upd))))


class FakeMetaCol:
    def __init__(self):
        self.updates = []

    def update_one(self, filt, upd, upsert=False):
        self.updates.append((filt, upd))


class ProgressSandbox(unittest.TestCase):
    """把进度/失败日志文件指到临时目录，避免污染工作区。"""

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self._old_progress = mig.PROGRESS_FILE
        self._old_failed = mig.FAILED_LOG
        mig.PROGRESS_FILE = os.path.join(self.tmp, 'progress.json')
        mig.FAILED_LOG = os.path.join(self.tmp, 'failed.log')

    def tearDown(self):
        mig.PROGRESS_FILE = self._old_progress
        mig.FAILED_LOG = self._old_failed
        shutil.rmtree(self.tmp, ignore_errors=True)


class TestPrimaryKeyContract(unittest.TestCase):
    """§6.6: --resume-from 解析为 int64，query 中 $gt 为数值而非 ObjectId。"""

    def test_resume_from_int64_query(self):
        resume = mig.parse_resume('731234567890123456')
        self.assertEqual(resume, 731234567890123456)
        query = mig.build_query(resume)
        gt = query['_id']['$gt']
        self.assertEqual(int(gt), 731234567890123456)          # 值精确（> 2^53 不丢精度）
        self.assertEqual(type(gt).__name__, 'Int64')           # BSON int64 编码，不是 ObjectId

    def test_resume_range_validation(self):
        with self.assertRaises(SystemExit):
            mig.parse_resume('0')
        with self.assertRaises(SystemExit):
            mig.parse_resume(str(2 ** 63))
        with self.assertRaises(SystemExit):
            mig.parse_resume('abc')

    def test_validate_long_id_rejects_non_int(self):
        self.assertTrue(mig.validate_long_id(1))
        self.assertTrue(mig.validate_long_id(2 ** 53 + 1))
        self.assertFalse(mig.validate_long_id(True))           # bool 是 int 子类，显式拒绝
        self.assertFalse(mig.validate_long_id('123'))
        self.assertFalse(mig.validate_long_id(3.5))


class TestProgressFile(ProgressSandbox):
    """§6.6: 旧纯十进制兼容恢复；24 位十六进制快速失败。"""

    def test_legacy_decimal_progress_compatible(self):
        with open(mig.PROGRESS_FILE, 'w', encoding='utf-8') as f:
            f.write('731234567890123400')
        self.assertEqual(mig.load_progress(), 731234567890123400)

    def test_objectid_hex_progress_fails_fast(self):
        with open(mig.PROGRESS_FILE, 'w', encoding='utf-8') as f:
            f.write('507f1f77bcf86cd799439011')
        with self.assertRaises(SystemExit):
            mig.load_progress()

    def test_v2_json_roundtrip_and_atomic_write(self):
        mig.save_progress(731234567890123456)
        self.assertFalse(os.path.exists(mig.PROGRESS_FILE + '.tmp'))   # 原子替换后无残留
        self.assertEqual(mig.load_progress(), 731234567890123456)
        with open(mig.PROGRESS_FILE, encoding='utf-8') as f:
            data = json.load(f)
        self.assertEqual(data['schema'], 2)
        self.assertEqual(data['idType'], 'int64')
        self.assertEqual(data['lastCommittedId'], 731234567890123456)


def pm_docs(n, start_id=1):
    return [{'_id': start_id + i, 'ck': f'pm:{1000 + i}-{2000 + i}'} for i in range(n)]


class TestDryRunConstantMemory(ProgressSandbox):
    """§6.6: dry-run 扫描 100 万条，UpdateOne 构造次数为 0，无 bulk 调用，不写进度。"""

    def test_dry_run_never_constructs_update_one(self):
        real_make = mig.make_pending
        constructed = []

        def spy(doc_id, pair):
            constructed.append(doc_id)
            return real_make(doc_id, pair)

        mig.make_pending = spy
        try:
            col = FakeCol(pm_docs(1_000_000))
            rc = mig.run(ns(apply=False), col, FakeMetaCol())
        finally:
            mig.make_pending = real_make
        self.assertEqual(rc, 0)
        self.assertEqual(len(constructed), 0)                  # UpdateOne 一次都没构造
        self.assertEqual(col.bulk_call_count, 0)
        self.assertFalse(os.path.exists(mig.PROGRESS_FILE))    # dry-run 不写 apply 进度


class TestApplyBoundedBatch(ProgressSandbox):
    """§6.6: apply 扫描 100 万条、batch=500 ⇒ 每批 ops 不超过 500。"""

    def test_apply_batch_size_bounded(self):
        col = FakeCol(pm_docs(1_000_000))
        meta = FakeMetaCol()
        rc = mig.run(ns(apply=True, batch=500), col, meta)
        self.assertEqual(rc, 0)
        self.assertTrue(all(len(ops) <= 500 for ops in col.bulk_calls))
        self.assertEqual(len(col.bulk_calls), 2000)            # 1_000_000 / 500

    def test_completion_marker_v2_written_and_progress_removed(self):
        col = FakeCol(pm_docs(10))
        meta = FakeMetaCol()
        rc = mig.run(ns(apply=True, batch=4), col, meta)
        self.assertEqual(rc, 0)
        self.assertEqual(len(meta.updates), 1)
        filt, upd = meta.updates[0]
        self.assertEqual(filt, {'_id': 'chat_msg_pr'})
        self.assertEqual(upd['$set']['version'], 2)
        self.assertEqual(upd['$set']['failed'], 0)
        self.assertFalse(os.path.exists(mig.PROGRESS_FILE))    # 完成后删除进度


class TestFailureSemantics(ProgressSandbox):
    """§6.6: 第二批部分失败 ⇒ 进度停在第一批，未写 version 2 完成标记，返回非 0。"""

    def test_second_batch_failure_stops_progress_and_blocks_marker(self):
        docs = pm_docs(8)                                       # batch=4 → 两批
        col = FakeCol(docs, fail_bulk_on_call=2, fail_update_ids={docs[6]['_id']})
        meta = FakeMetaCol()
        rc = mig.run(ns(apply=True, batch=4), col, meta)
        self.assertEqual(rc, 1)                                 # 非零退出
        # 进度停在第一批末 id（docs[3]），不被第二批失败越过
        self.assertEqual(mig.load_progress(), docs[3]['_id'])
        self.assertEqual(len(meta.updates), 0)                  # 未写完成标记
        # 失败日志保留审计（逐条重试失败 1 条）
        with open(mig.FAILED_LOG, encoding='utf-8') as f:
            lines = [json.loads(x) for x in f if x.strip()]
        self.assertEqual(len(lines), 1)
        self.assertEqual(lines[0]['id'], docs[6]['_id'])

    def test_rerun_after_failure_resumes_from_last_committed(self):
        docs = pm_docs(8)
        col = FakeCol(docs, fail_bulk_on_call=2, fail_update_ids={docs[6]['_id']})
        mig.run(ns(apply=True, batch=4), col, FakeMetaCol())
        # 修复故障后重跑：从第一批末 id 续跑（query._id.$gt = docs[3]）
        col2 = FakeCol(docs)
        rc = mig.run(ns(apply=True, batch=4), col2, FakeMetaCol())
        self.assertEqual(rc, 0)
        # 重跑处理的是剩余 4 条（$set pr 幂等，重放已成功条目亦无害）
        self.assertEqual(sum(len(ops) for ops in col2.bulk_calls), 4)


class TestMalformed(ProgressSandbox):
    """§6.6: malformed > 0 默认非 0 退出且不写完成标记；--allow-malformed 显式放行。"""

    def test_malformed_blocks_completion_by_default(self):
        docs = pm_docs(4) + [{'_id': 5, 'ck': 'pm:bad-format'}]  # 1 条非法 ck（pm: 前缀但格式错）
        col = FakeCol(docs)
        meta = FakeMetaCol()
        rc = mig.run(ns(apply=True, batch=10), col, meta)
        self.assertEqual(rc, 1)
        self.assertEqual(len(meta.updates), 0)

    def test_allow_malformed_writes_marker_with_count(self):
        docs = pm_docs(4) + [{'_id': 5, 'ck': 'pm:bad-format'}]
        col = FakeCol(docs)
        meta = FakeMetaCol()
        rc = mig.run(ns(apply=True, batch=10, allow_malformed=True), col, meta)
        self.assertEqual(rc, 0)
        filt, upd = meta.updates[0]
        self.assertEqual(upd['$set']['malformed'], 1)
        self.assertTrue(upd['$set']['allowMalformed'])


class TestPrecisionAndIdempotency(ProgressSandbox):
    """§6.6: _id > 2^53 不丢精度；重跑已成功记录结果不变（$set pr 幂等）。"""

    def test_big_id_no_precision_loss(self):
        big = 2 ** 53 + 1
        pending = mig.make_pending(big, (1000, 2000))
        self.assertEqual(pending.filter, {'_id': big})          # 精确 int，无 float 化
        self.assertEqual(pending.update, {'$set': {'pr': [1000, 2000]}})

    def test_rerun_idempotent_updates(self):
        col = FakeCol(pm_docs(3))
        rc1 = mig.run(ns(apply=True, batch=10), col, FakeMetaCol())
        self.assertEqual(rc1, 0)
        col2 = FakeCol(pm_docs(3))                              # 模拟「已全部成功」后重跑
        rc2 = mig.run(ns(apply=True, batch=10), col2, FakeMetaCol())
        self.assertEqual(rc2, 0)
        # 幂等：重放的 bulk ops 数量与首次一致，且每批内容仍是确定性 $set pr
        # （update 语义由 make_pending 纯函数保证，见 test_big_id_no_precision_loss）
        self.assertEqual([len(ops) for ops in col2.bulk_calls], [len(ops) for ops in col.bulk_calls])


if __name__ == '__main__':
    unittest.main()
