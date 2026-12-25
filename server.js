/* TPE Boiler Simulator — เซิร์ฟเวอร์เล็กๆ ทำ 2 อย่าง
   1) เปิดหน้าเว็บ index.html
   2) ส่งต่อตำแหน่งของแต่ละคนให้คนอื่นเห็น (WebSocket ที่ /ws)
   ไม่เก็บข้อมูลใดๆ ลงดิสก์ ปิดเซิร์ฟเวอร์แล้วหายหมด                              */
const http = require('http'), fs = require('fs'), path = require('path'), zlib = require('zlib'), os = require('os');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_PEOPLE = 40;      // จำนวนคนสูงสุดในห้อง
const MAX_BYTES = 3000;     // ขนาดข้อความสูงสุดต่อครั้ง
const SEND_EVERY = 100;     // ส่งตำแหน่งรวมทุกกี่มิลลิวินาที

// ---------- หน้าเว็บ ----------
const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8')
  .replace('<head>', '<head><script>window.TPE_WS=1</script>');          // บอกหน้าเว็บว่ามีห้องรวมให้ต่อ
const page = Buffer.from(html), pageGz = zlib.gzipSync(page);

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/healthz') { res.writeHead(200); return res.end('ok'); }
  if (url !== '/' && url !== '/index.html') { res.writeHead(404); return res.end('not found'); }
  const gz = /\bgzip\b/.test(req.headers['accept-encoding'] || '');
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache', ...(gz ? { 'Content-Encoding': 'gzip' } : {}) });
  res.end(gz ? pageGz : page);
});

// ---------- ห้องรวม ----------
const wss = new WebSocketServer({ noServer: true, maxPayload: MAX_BYTES });
const people = new Map();   // id -> { ws, state, dirty, n, alive }
let nextId = 1;

server.on('upgrade', (req, socket, head) => {
  let sameSite = true;
  try { sameSite = !req.headers.origin || new URL(req.headers.origin).host === req.headers.host; } catch { sameSite = false; }
  if (req.url.split('?')[0] !== '/ws' || !sameSite) return socket.destroy();
  wss.handleUpgrade(req, socket, head, ws => wss.emit('connection', ws));
});

wss.on('connection', ws => {
  if (people.size >= MAX_PEOPLE) { ws.send('{"t":"full"}'); return ws.close(); }
  const id = String(nextId++), me = { ws, state: null, dirty: false, n: 0, alive: true };
  people.set(id, me);
  ws.send(JSON.stringify({ t: 'hi', id }));
  const now = {};                                                        // คนที่อยู่ก่อนแล้ว
  for (const [k, p] of people) if (k !== id && p.state) now[k] = p.state;
  ws.send(JSON.stringify({ t: 'b', l: now }));
  console.log(`+ คนที่ ${id} เข้ามา (รวม ${people.size})`);

  ws.on('message', raw => {
    if (++me.n > 25) return;                                             // เกิน 25 ครั้งต่อวินาทีไม่รับ
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m && m.t === 's' && m.d && typeof m.d === 'object' && !Array.isArray(m.d)) { me.state = m.d; me.dirty = true; }
  });
  ws.on('pong', () => { me.alive = true; });
  ws.on('error', () => {});
  ws.on('close', () => {
    people.delete(id);
    const bye = JSON.stringify({ t: 'x', id });
    for (const p of people.values()) if (p.ws.readyState === 1) p.ws.send(bye);
    console.log(`- คนที่ ${id} ออกไป (เหลือ ${people.size})`);
  });
});

setInterval(() => {                                                      // รวมคนที่ขยับแล้วส่งทีเดียว
  const l = {}; let any = false;
  for (const [k, p] of people) if (p.dirty) { l[k] = p.state; p.dirty = false; any = true; }
  if (!any) return;
  const msg = JSON.stringify({ t: 'b', l });
  for (const p of people.values()) if (p.ws.readyState === 1 && p.ws.bufferedAmount < 1e6) p.ws.send(msg);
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
