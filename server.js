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
  .replace('<head>', '<head><script>window.TPE_WS=1</script>')            // บอกหน้าเว็บว่ามีห้องรวมให้ต่อ
  .replace('</title>', '</title><link rel="manifest" href="/manifest.webmanifest"><link rel="apple-touch-icon" href="/icon-180.png"><link rel="icon" href="/icon-192.png"><meta name="theme-color" content="#0f1a24"><meta name="mobile-web-app-capable" content="yes"><meta name="apple-mobile-web-app-capable" content="yes"><meta name="apple-mobile-web-app-title" content="TPE Boiler"><meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">');
const page = Buffer.from(html), etag = '"' + crypto.createHash('sha1').update(page).digest('hex').slice(0, 20) + '"';
// เครื่องฟรีของ Render ซีพียูน้อยมาก ตอนเพิ่งตื่นจึงบีบแบบเร็วก่อน แล้วค่อยบีบให้เล็กลงทีละอย่างเบื้องหลัง
let pageGz = zlib.gzipSync(page, { level: 1 }), pageBr = null;
setTimeout(() => zlib.gzip(page, { level: 6 }, (e, b) => { if (!e) pageGz = b;
  zlib.brotliCompress(page, { params: { [zlib.constants.BROTLI_PARAM_QUALITY]: 6, [zlib.constants.BROTLI_PARAM_LGWIN]: 22 } }, (e2, b2) => { if (!e2) pageBr = b2; }); }), 8000);

// ติดตั้งไว้หน้าจอหลักได้เหมือนแอป และเปิดครั้งต่อไปได้ทันทีแม้เซิร์ฟเวอร์ยังไม่ตื่น
const ICON = { 180: 'iVBORw0KGgoAAAANSUhEUgAAALQAAAC0CAMAAAAKE/YAAAAAYFBMVEXwiSruiCvrhyznhS3hhC/agTHRfjTKezbBeDm0cz2pb0Cea0SUZ0eJY0p+X01yW1FoV1RhVFdZUllNTl1GS18/SGE5RmMvQmYpQWglP2kfPWsbPGwYOm0VOW4TOW8SOG/4ufRhAAAEEUlEQVR4Xu2ai3KqUAxFoyi+qpa2tmpR/v8v7yCo0JbX2Tu5w0zWF6zZE3JCzpFshMgInV3aDC8PKzxpKzxpKzxpKzxpKzxpKzxpKzxpKzxpKzxpKzxpKzxpKzxpKzxpKzxpKzxpKzxpKzxpKzxpKzzpGudULXi9pF8+xid9mOxGJ31dymJ00m8i8qllrVTTl1hEXkYmnYiIRGcla52kr4tcWrajks4rOo/6pGOtk/SqkNaqahXpz0kpPTmoRK0ivS2dRRYqZ7mGdDp/SOt8ixrS709nmWhMIBrSm4q0zBU6iIJ0OqtKy+pC/xgVpKvVoXPEKEg/e0fBJGFHrSBdHOEVIna35kuf7ifLk/mRmzVfupw7aiy48x5f+mdJ31hRT0a+9H1YqrNhFghfut6lHzB/c+nSx5+9Q6Hx0aV/Hi0PprwphC69b0haZPbFqmu69J/NoyBmNT669Loxad7sRJdetkiz/hlJ0tdHueZbmmY4sxNHOt08huaGNl0SUVZlHOm9vJZRX3+PS/Up5JvQQijSX5HMykHuu7U6SKsQhvQ1HzfWRVmfuqTlDY+aIf16E93fZJpO8SdzvFsTpI/Ftzd97ydN6HsE6fssGuXDRXfShFUILl0UR0701qemRZbPrh4GLH2qNObJNj13fogi8BEDS9fWSRInHX26mJzA/Q0q/dEn2V+Apzkoffm15OgFeFsHSt8uhALA/mIw6bR9pmsG+znHpEODBm/rMOnWib8V6FOEpA8B1VyyDjtWCiDpl3DpGdKqEelr5UJoMMj6F5H+HGxaoZhkw0Ckm/cyPUCeKCDSbSuOTpZhIcMfYtgRXjL7P9KXaWecbQBrdqA8evyktAGsIwFpqHkI0vMA6bBR+gEw6AHSjevzftx+3sMApEeZNFjTwCoSSBrsHsCTCkAa69MRsPwApLET8X8d4/WVx0CQv0QkaWjKu2/hQ0CkofYBnOKQdMelUCtxSMJ3kKTbLjq7gN7OQtJAfQBHC1ge4XsPpOGh0n89/ekFdlsElUfo0lQWyNYDTTo0amAshTdMWdbwYqmDFdLv8KTzy9rBRMjBwpCuXG71BjnBOdLDxyZkVGJJfw9cUi+BhQdNOjsNusOIgT8WonR2HGAdM97KYodLybH3Vm/BcOZIZ+eeC9Q1/myC0vIKLrse28jpDviZrUIpj5xDZ4kskRsLHenssm99KDbfY0OSStJZlp13jTdH8x3jlRiz5T1Jk9UfTyemqwQ/ULSSvnFKNnFFfBJvEk7LqED7EKucD8l+t93u9smBLkxsebaoJK2NS1vhSVvhSVvhSVvhSVvhSVvhSVvhSVvhSVvhSVvhSVvhSVvhSVvhSVvhSVvhSVvhSVvhSVvhSVvhSVvhSVvhSVsxyqT/AVvhstkGJoDxAAAAAElFTkSuQmCC', 192: 'iVBORw0KGgoAAAANSUhEUgAAAMAAAADACAMAAABlApw1AAAAYFBMVEXwiSrviCrphyzmhS3hhC/cgjDUfzPFeTe7djq1czypb0CgbEOXaEaJY0qDYUx8X05tWVNiVVZaU1hWUVpOTlxGS187R2IyRGUpQGgjPmoePGsZOm0XOm4UOW4TOW8SOG8uOUcJAAAEbUlEQVR4Xu2bCXKrQAxEZWPiLSGO433j/rf8BQZvYRnTra+iSu8EPLdm0GiwpD1Hev78LmCOl5A1noA1noA1noA1noA1noA1noA1noA1noA1noA1noA1noA1noA1noA1noA1noA1noA1noA1noA1noA1noA12gnsjsqG2gKzdb8FVvLVa4HTWD56LbAQkY2ugeoaOMYi8tljgSwAifaqBpoJ5AGIJL0VyAMQGalGoJjAZXwV0N1JFQVWxfPLcKtYRIoCs1JAJhc9Az2B/fAmIIs+ChRLOCfSKyK9BMolnDNWa0rVBLaDewVp7kRqAt9Pzy+DpdIyUBOYPAtIpNTUaQkcnitIRD50XshaAr8vAYjI5KRRRVoCX38FdBprLYGnTbTkWyECJYG/SyBDYytSElhXVJCIDPkzCiWBl7fAjRG9p1ASmFcnoLCZKglUruGcCbkr0hG4RHUJiMzO1L1IR2BX//zsE6aOQM0mVPDDjEBHYNmUAHcz1RF4PI1VEO94GTAF7quzqhN6hNjXEQXW90n6Z2MJURcyT+A8Ht7OLLXvsZLBL6uIeAILkUlZRPeRUB0j1jKgCeyyd1c5/5m2lZDIlDTsYglc8mcui+j1QFwFadjFEvi5PmNx8A0RiDhFRBLYjYofeXLIVmeIgMwo65gk8DDIzYYPQQKyYhhwBIoCulbRJg1ZxNm8kdGXUgT217ukgmFybN9GcxhdHUXg9b0Vf7Rvo3lYhEkRQ2D9ZwoXCiECgsAlbMlWMcaXMUGguflvBh+z4AK3y8gu4Nf4uEDFGDecCJ5R4AIBjVsDcFsNC7xcJb3LHF3GsEDy7iM/E6NdNSxQP4MLA715QgW2YY9ZD3osQAVaBijtoBspKtB6fG9jAq5iVABdAhLbCpwfvujoSH6E6w6YQOMYOgzwzgYUaB5DBwH2c6AA1AhdAU/GoADSSheAX4GAAo+n+Y7YChASAPtRMIHbl4ndsV3Em+4PXmK7jR5ggQF4JgNLKH0aaXUB/X8BKoAdKLN77+5dRA4qAB7IBP6GCBWAtyFwE4IFjg1fRYQwQsejaAIB93mN2E8lwHYOfA/jJZSeoI00RisILyFsH8L/XwOvgaf/CbwL4R9OuEDrlx0NEP6nSBDYl1esbxODB3rGmzij83CLcMPESCA9d7xjonwuQSihNN12eh1zPlihCKTLDveUpE+GOAJdXgb4K4C2iNM0vbw95J2jNxsFpATSU+DXBSW073dZAunprQzmcA/ETiBNL0nwSh4kpPphdKMPLAN30xE4jHuCVkIZ26A32gScBCkKpOdFa180WvDKh11CGfuvxjub6Iv9dzhqCeXsktozWpywH5/TzL1yXM4qYohmS3CKWAk/gZzjKpk+BBFPk5XG0yslUHLYrJaLxXK1IZxbalFK4P/hAtZ4AtZ4AtZ4AtZ4AtZ4AtZ4AtZ4AtZ4AtZ4AtZ4AtZ4AtZ4AtZ4AtZ4AtZ4AtZ4AtZ4AtZ4AtZ4AtZ4AtZ4AtZ4AtZ4Atb0PoF/KdmWTLgpVEAAAAAASUVORK5CYII=', 512: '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' };
const manifest = url => {                                                // ไอคอนบนหน้าจอโฮม เปิดมาแบบเดียวกับตอนที่กดเพิ่ม (เช่น ศึกษาดูงานที่โรงไหน)
  const s = new URLSearchParams(url.split('?')[1] || '').get('s') || '';
  const q = s.split('&').filter(x => /^(visit|learn)=?$|^at=[a-z]{2,4}$|^room=[a-z0-9-]{2,60}$/.test(x)).join('&');
  return JSON.stringify({ name: 'TPE Boiler Simulator', short_name: 'TPE Boiler', lang: 'th', id: '/', start_url: '/' + (q ? '?' + q : ''), scope: '/', display: 'fullscreen', display_override: ['fullscreen', 'standalone'], orientation: 'landscape', background_color: '#0f1a24', theme_color: '#0f1a24',
    icons: [192, 512].map(n => ({ src: `/icon-${n}.png`, sizes: `${n}x${n}`, type: 'image/png', purpose: 'any maskable' })) });
};
const small = {
  // ถามเซิร์ฟเวอร์ก่อนเสมอ ถ้า 3 วินาทียังไม่ตอบ (กำลังตื่น) ใช้หน้าที่เก็บไว้ในมือถือไปก่อน
  '/sw.js': ['text/javascript', `const V='tpe';
self.addEventListener('install',()=>self.skipWaiting());
self.addEventListener('activate',e=>e.waitUntil(self.clients.claim()));
self.addEventListener('fetch',e=>{const r=e.request;if(r.mode!=='navigate'||new URL(r.url).pathname!=='/')return;
 e.respondWith((async()=>{const c=await caches.open(V),old=await c.match('/'),good=x=>x&&x.ok&&x.headers.get('x-tpe');
  const net=fetch(r).then(x=>{if(good(x))e.waitUntil(c.put('/',x.clone()));return x});if(!old)return net;
  e.waitUntil(net.catch(()=>{}));
  try{const x=await Promise.race([net,new Promise(q=>setTimeout(q,3000))]);return good(x)?x:old}catch(_){return old}})())});`],
  ...Object.fromEntries(Object.entries(ICON).map(([n, b]) => [`/icon-${n}.png`, ['image/png', Buffer.from(b, 'base64')]])),
};

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/healthz') { res.writeHead(200); return res.end('ok'); }
  if (url === '/manifest.webmanifest') { res.writeHead(200, { 'Content-Type': 'application/manifest+json; charset=utf-8', 'Cache-Control': 'no-cache' }); return res.end(manifest(req.url)); }
  const f = Object.hasOwn(small, url) ? small[url] : null;
  if (f) { res.writeHead(200, { 'Content-Type': f[0] + (/image/.test(f[0]) ? '' : '; charset=utf-8'), 'Cache-Control': /image/.test(f[0]) ? 'public, max-age=86400' : 'no-cache' }); return res.end(f[1]); }
  if (url !== '/' && url !== '/index.html') { res.writeHead(404); return res.end('not found'); }
  const head = { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache', ETag: etag, Vary: 'Accept-Encoding', 'X-TPE': '1' };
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
  try { const h = req.headers.origin && new URL(req.headers.origin).host;   // หน้าเว็บที่แยกไปไว้แบบ Static Site ก็ต่อห้องนี้ได้
    sameSite = !h || h === req.headers.host || /^[a-z0-9-]+\.(onrender\.com|github\.io)$/.test(h); } catch { sameSite = false; }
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
