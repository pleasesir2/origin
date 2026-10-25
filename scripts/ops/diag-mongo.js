const { MongoClient } = require('mongodb');
(async () => {
  const c = new MongoClient('mongodb://192.168.0.103:27017', { serverSelectionTimeoutMS: 5000 });
  await c.connect();
  const db = c.db('playmore_chat');
  const count = await db.collection('chat_msg').countDocuments();
  console.log('chat_msg 总数 =', count);
  const sample = await db.collection('chat_msg').find().sort({ _id: -1 }).limit(3).toArray();
  console.log('最近 3 条：');
  for (const d of sample) console.log(JSON.stringify(d));
  const meta = await db.collection('chat_channel_meta').find().toArray();
  console.log('chat_channel_meta =', JSON.stringify(meta));
  await c.close();
})().catch(e => { console.error('ERR', e.message); process.exit(1); });
