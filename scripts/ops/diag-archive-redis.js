// 诊断脚本：查归档 Stream 状态（各 cell XLEN / 消费组 pending / 抽样 entry 字段）
const net = require('net');

const HOST = '192.168.0.103';
const PORT = 6379;

const sock = net.connect(PORT, HOST);
sock.setTimeout(5000);

let buf = Buffer.alloc(0);
const pending = [];
let depth = 0;

// 极简 RESP 解析
function parse() {
  while (true) {
    if (buf.length < 2) return null;
    const type = String.fromCharCode(buf[0]);
    const lineEnd = buf.indexOf('\r\n');
    if (lineEnd < 0) return null;
    const head = buf.slice(1, lineEnd).toString();
    if (type === '+' || type === '-' || type === ':' || type === '_' || type === ',' || type === '#') {
      buf = buf.slice(lineEnd + 2);
      return head;
    } else if (type === '$') {
      const len = parseInt(head, 10);
      if (len === -1) { buf = buf.slice(lineEnd + 2); return null; }
      const total = lineEnd + 2 + len + 2;
      if (buf.length < total) return null;
      const s = buf.slice(lineEnd + 2, lineEnd + 2 + len).toString();
      buf = buf.slice(total);
      return s;
    } else if (type === '*') {
      const n = parseInt(head, 10);
      if (n === -1) { buf = buf.slice(lineEnd + 2); return null; }
      if (depth === 0 && n === 0) { buf = buf.slice(lineEnd + 2); return []; }
      buf = buf.slice(lineEnd + 2);
      depth = n;
      const arr = [];
      const sub = () => {
        if (arr.length >= depth) return arr;
        const v = parse();
        if (v === null && buf.length === 0) return null;
        arr.push(v);
        if (arr.length < depth) return sub();
        depth = 0;
        return arr;
      };
      return sub();
    } else {
      throw new Error('unknown type ' + type);
    }
  }
}

function cmd(args) {
  return new Promise((resolve, reject) => {
    const entry = { resolve, reject };
    pending.push(entry);
    let out = '*' + args.length + '\r\n';
    for (const a of args) {
      const s = String(a);
      out += '$' + Buffer.byteLength(s) + '\r\n' + s + '\r\n';
    }
    sock.write(out);
  });
}

sock.on('data', d => { buf = Buffer.concat([buf, d]); flush(); });
sock.on('error', e => { console.error('CONN ERROR', e.message); process.exit(1); });
sock.on('timeout', () => { console.error('TIMEOUT'); process.exit(1); });

function flush() {
  while (pending.length > 0) {
    const mark = buf.length;
    const v = parse();
    if (v === null && buf.length === mark) break;
    const p = pending.shift();
    p.resolve(v);
    if (buf.length === 0) break;
  }
}

function fmt(v, d = 0) {
  if (v === null) return '(nil)';
  if (Array.isArray(v)) return '[\n' + ' '.repeat(d + 2) + v.map(x => fmt(x, d + 2)).join(',\n' + ' '.repeat(d + 2)) + '\n' + ' '.repeat(d) + ']';
  return v;
}

(async () => {
  const info = await cmd(['PING']);
  console.log('PING:', info);

  // 1) 各 cell 归档 Stream 长度
  let totalLen = 0;
  const lens = [];
  for (let i = 0; i < 32; i++) {
    const key = `chat:{c${i}}:arch`;
    const len = await cmd(['XLEN', key]);
    const n = parseInt(len, 10) || 0;
    totalLen += n;
    if (n > 0) lens.push(`${key}=${n}`);
  }
  console.log('=== cell 布局归档 Stream XLEN：total =', totalLen);
  console.log(lens.join(', ') || '(全部为空)');
  const legacyLen = await cmd(['XLEN', 'chat:arch']);
  console.log('legacy chat:arch XLEN =', legacyLen);

  // 2) 消费组状态（抽查 c0 与有积压的 cell）
  const probeKeys = totalLen > 0 ? [] : [];
  for (let i = 0; i < 32; i++) {
    const key = `chat:{c${i}}:arch`;
    const groups = await cmd(['XINFO', 'GROUPS', key]);
    if (Array.isArray(groups) && groups.length > 0) {
      console.log(`\n=== XINFO GROUPS ${key}:`);
      console.log(fmt(groups));
      const g = groups;
      // pending 数组里 name 后跟 {pending}
    }
  }

  // 3) 有数据的 cell 抽 1 条 entry 看字段
  for (const item of lens.slice(0, 3)) {
    const key = item.split('=')[0];
    const entries = await cmd(['XRANGE', key, '-', '+', 'COUNT', '1']);
    console.log(`\n=== XRANGE ${key} 1 条：`);
    console.log(fmt(entries));
  }

  sock.end();
  process.exit(0);
})().catch(e => { console.error('FATAL', e); process.exit(1); });
