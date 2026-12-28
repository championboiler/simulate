/* TPE Boiler Simulator — เซิร์ฟเวอร์เล็กๆ ทำ 2 อย่าง
   1) เปิดหน้าเว็บ index.html
   2) ส่งต่อตำแหน่งของแต่ละคนให้คนอื่นเห็น (WebSocket ที่ /ws)
   ไม่เก็บข้อมูลใดๆ ลงดิสก์ ปิดเซิร์ฟเวอร์แล้วหายหมด                              */
const http = require('http'), fs = require('fs'), path = require('path'), zlib = require('zlib'), os = require('os'), crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_PEOPLE = +process.env.MAX_PEOPLE || 80;   // จำนวนคนสูงสุดในแมพ พอสำหรับหนึ่งชั้นเรียน
const MAX_BYTES = 3000;     // ขนาดข้อความสูงสุดต่อครั้ง
const SEND_EVERY = 150;     // ส่งตำแหน่งรวมทุกกี่มิลลิวินาที
const NEAR = 95;            // คนที่อยู่ไกลกว่านี้ (เมตร) ส่งให้แค่วินาทีละครั้ง ประหยัดเน็ต
const CLOSEST = 16;         // แต่ละรอบส่งถี่เฉพาะคนที่อยู่ใกล้สุดเท่านี้ ที่เหลือส่งห่าง

// ---------- หน้าเว็บ ----------
const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8')
  .replace('<head>', '<head><script>window.TPE_WS=1</script>');          // บอกหน้าเว็บว่ามีห้องรวมให้ต่อ
const page = Buffer.from(html), pageGz = zlib.gzipSync(page, { level: 9 }), etag = '"' + crypto.createHash('sha1').update(page).digest('hex').slice(0, 20) + '"';
let pageBr = null;                                                       // บีบแบบ brotli เล็กกว่า ทำเบื้องหลังหลังเปิดเครื่อง
zlib.brotliCompress(page, { params: { [zlib.constants.BROTLI_PARAM_QUALITY]: 9, [zlib.constants.BROTLI_PARAM_LGWIN]: 22 } }, (e, b) => { if (!e) pageBr = b; });

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/healthz') { res.writeHead(200); return res.end('ok'); }
  if (url !== '/' && url !== '/index.html') { res.writeHead(404); return res.end('not found'); }
  const head = { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache', ETag: etag, Vary: 'Accept-Encoding' };
  // เคยเปิดแล้วและไฟล์ยังเป็นรุ่นเดิม ไม่ต้องส่งซ้ำ
  if ((req.headers['if-none-match'] || '').replace(/^W\//, '') === etag) { res.writeHead(304, head); return res.end(); }
  const ok = req.headers['accept-encoding'] || '', enc = pageBr && /\bbr\b/.test(ok) ? 'br' : /\bgzip\b/.test(ok) ? 'gzip' : '';
  const body = enc === 'br' ? pageBr : enc ? pageGz : page;
  res.writeHead(200, { ...head, 'Content-Length': body.length, ...(enc ? { 'Content-Encoding': enc } : {}) });
  res.end(req.method === 'HEAD' ? undefined : body);
});

// ---------- ห้องรวม ----------
const wss = new WebSocketServer({ noServer: true, maxPayload: MAX_BYTES,
  perMessageDeflate: { threshold: 80, concurrencyLimit: 4, zlibDeflateOptions: { level: 3, memLevel: 7 } } });   // ตำแหน่งซ้ำๆ บีบได้มาก
const people = new Map();   // id -> { ws, state, json, ver, sent, n, alive }
let nextId = 1;

server.on('upgrade', (req, socket, head) => {
  let sameSite = true;
  try { sameSite = !req.headers.origin || new URL(req.headers.origin).host === req.headers.host; } catch { sameSite = false; }
  if (req.url.split('?')[0] !== '/ws' || !sameSite) return socket.destroy();
  wss.handleUpgrade(req, socket, head, ws => wss.emit('connection', ws));
});

wss.on('connection', ws => {
  if (people.size >= MAX_PEOPLE) { ws.send('{"t":"full"}'); return ws.close(); }
  const id = String(nextId++), me = { ws, state: null, json: '', ver: 0, sent: new Map(), n: 0, alive: true };
  people.set(id, me);
  ws.send(JSON.stringify({ t: 'hi', id }));
  console.log(`+ คนที่ ${id} เข้ามา (รวม ${people.size})`);

  ws.on('message', raw => {
    if (++me.n > 25) return;                                             // เกิน 25 ครั้งต่อวินาทีไม่รับ
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m && m.t === 's' && m.d && typeof m.d === 'object' && !Array.isArray(m.d)) { me.state = m.d; me.json = JSON.stringify(m.d); me.ver++; }
  });
  ws.on('pong', () => { me.alive = true; });
  ws.on('error', () => {});
  ws.on('close', () => {
    if (!people.delete(id)) return;
    for (const p of people.values()) p.sent.delete(id);
    const bye = JSON.stringify({ t: 'x', id });
    for (const p of people.values()) if (p.ws.readyState === 1) p.ws.send(bye);
    console.log(`- คนที่ ${id} ออกไป (เหลือ ${people.size})`);
  });
});

const at = p => (Array.isArray(p.state?.p) && p.state.p.length === 3 ? p.state.p : null);
let turn = 0;
setInterval(() => {                                                      // แต่ละคนได้เฉพาะคนที่ขยับ คนใกล้ส่งถี่ คนไกลส่งห่าง
  if (people.size > 25 && turn % 2) { turn++; return; }                  // คนเยอะ ส่งห่างลงครึ่งหนึ่ง ประหยัดเน็ต
  const slow = ++turn % 7 === 0;
  for (const [id, me] of people) {
    if (me.ws.readyState !== 1 || me.ws.bufferedAmount > 1e6) continue;
    const a = at(me); let msg = '', list = [];
    for (const [k, p] of people) {
      if (k === id || !p.ver || me.sent.get(k) === p.ver) continue;
      const b = at(p), d = a && b ? Math.hypot(a[0] - b[0], a[2] - b[2]) : 0;
      if (slow || d <= NEAR) list.push([d, k, p]);
    }
    if (!slow && list.length > CLOSEST) list = list.sort((x, y) => x[0] - y[0]).slice(0, CLOSEST);
    for (const [, k, p] of list) { me.sent.set(k, p.ver); msg += (msg ? ',' : '') + '"' + k + '":' + p.json; }
    if (msg) me.ws.send('{"t":"b","l":{' + msg + '}}');
  }
}, SEND_EVERY);
setInterval(() => { for (const p of people.values()) p.n = 0; }, 1000);
setInterval(() => {                                                      // ตัดคนที่หลุดไปแล้ว
  for (const p of people.values()) { if (!p.alive) { p.ws.terminate(); continue; } p.alive = false; p.ws.ping(); }
}, 25000);

server.listen(PORT, () => {
  console.log(`TPE Boiler Simulator พร้อมแล้ว: http://localhost:${PORT}`);
  for (const list of Object.values(os.networkInterfaces())) for (const a of list || [])
    if (a.family === 'IPv4' && !a.internal) console.log(`  เครื่องอื่นในวง Wi-Fi เดียวกันเปิด: http://${a.address}:${PORT}`);
});
