// 诊断脚本2：c15 归档 Stream 抽样 + 消费组 pending 详情
const net = require('net');
const HOST = '192.168.0.103', PORT = 6379;
const sock = net.connect(PORT, HOST);
sock.setTimeout(5000);
let buf = Buffer.alloc(0);
const pending = [];

function parse() {
  while (true) {
    if (buf.length < 2) return null;
    const type = String.fromCharCode(buf[0]);
    const lineEnd = buf.indexOf('\r\n');
    if (lineEnd < 0) return null;
    const head = buf.slice(1, lineEnd).toString();
    if ('+:-_,#'.includes(type)) { buf = buf.slice(lineEnd + 2); return head; }
    if (type === '$') {
      const len = parseInt(head, 10);
      if (len === -1) { buf = buf.slice(lineEnd + 2); return null; }
      const total = lineEnd + 2 + len + 2;
      if (buf.length < total) return null;
      const s = buf.slice(lineEnd + 2, lineEnd + 2 + len).toString();
      buf = buf.slice(total);
      return s;
    }
    if (type === '*') {
      const n = parseInt(head, 10);
      if (n === -1) { buf = buf.slice(lineEnd + 2); return null; }
      buf = buf.slice(lineEnd + 2);
      if (n === 0) return [];
      const arr = [];
      const want = n;
      const sub = () => {
        if (arr.length >= want) return arr;
        const mark = buf.length;
        const v = parse();
        if (v === null && buf.length === mark) return null;
        arr.push(v);
        return arr.length < want ? sub() : arr;
      };
      return sub();
    }
    throw new Error('unknown type ' + type);
  }
}
function cmd(args) {
  return new Promise((resolve) => {
    pending.push({ resolve });
    let out = '*' + args.length + '\r\n';
    for (const a of args) { const s = String(a); out += '$' + Buffer.byteLength(s) + '\r\n' + s + '\r\n'; }
    sock.write(out);
  });
}
sock.on('data', d => {
  buf = Buffer.concat([buf, d]);
  while (pending.length > 0) {
    const mark = buf.length;
    const v = parse();
    if (v === null && buf.length === mark) break;
    pending.shift().resolve(v);
    if (buf.length === 0) break;
  }
});
sock.on('error', e => { console.error('CONN ERROR', e.message); process.exit(1); });

function fmt(v, d = 0) {
  if (v === null) return '(nil)';
  if (Array.isArray(v)) {
    // 内联数组：元素都是标量时单行输出
    if (v.every(x => !Array.isArray(x))) return '[' + v.join(', ') + ']';
    return '[\n' + ' '.repeat(d + 2) + v.map(x => fmt(x, d + 2)).join(',\n' + ' '.repeat(d + 2)) + '\n' + ' '.repeat(d) + ']';
  }
  return v;
}

(async () => {
  const key = 'chat:{c15}:arch';
  console.log('=== XRANGE', key, '前 3 条：');
  console.log(fmt(await cmd(['XRANGE', key, '-', '+', 'COUNT', '3'])));
  console.log('\n=== XINFO GROUPS：');
  console.log(fmt(await cmd(['XINFO', 'GROUPS', key])));
  console.log('\n=== XINFO CONSUMERS：');
  console.log(fmt(await cmd(['XINFO', 'CONSUMERS', key, 'arch-cg'])));
  console.log('\n=== XPENDING 摘要：');
  console.log(fmt(await cmd(['XPENDING', key, 'arch-cg'])));
  console.log('\n=== 抽样频道 meta（验证 cell 路由）：');
  const chans = ['chat:{c15}:ch:wd:1001:m', 'chat:{c15}:ch:wd:1002:m'];
  for (const c of chans) {
    const r = await cmd(['HGETALL', c]);
    console.log(c, '=>', fmt(r));
  }
  console.log('\n=== 扫描频道 stream key 分布（CELL 归属抽样）：');
  let cursor = '0', keys = [];
  do {
    const r = await cmd(['SCAN', cursor, 'MATCH', 'chat:*:ch:*:m', 'COUNT', '500']);
    cursor = r[0];
    keys = keys.concat(r[1]);
  } while (cursor !== '0' && keys.length < 500);
  console.log('频道 meta key 总数(<=500):', keys.length);
  console.log(keys.slice(0, 20).join('\n'));
  sock.end();
  setTimeout(() => process.exit(0), 300);
})().catch(e => { console.error('FATAL', e); process.exit(1); });
