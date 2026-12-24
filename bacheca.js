// Bacheca condivisa minima: MQTT 3.1.1 via WebSocket sul broker pubblico HiveMQ, un messaggio "retained" per recensione.
// Uso: const b = bacheca(topic, (id, dati) => ..., online => ...); await b.invia(dati)
function bacheca(topic, ricevuto, stato = () => {}) {
  const enc = new TextEncoder(), dec = new TextDecoder();
  const casuale = () => Array.from(crypto.getRandomValues(new Uint8Array(8)), b => b.toString(16).padStart(2, '0')).join('');
  const str = s => { const b = enc.encode(s); return [b.length >> 8, b.length & 255, ...b]; };
  const pacco = (tipo, corpo) => { const l = []; let n = corpo.length; do { l.push(n > 127 ? n & 127 | 128 : n); n >>= 7; } while (n); return new Uint8Array([tipo, ...l, ...corpo]); };
  let ws, pronto = false, buf = new Uint8Array(0), num = 1, ping;
  const attese = new Map();
  const leggi = () => {
    for (;;) {
      let p = 1, len = 0, k = 0, b;
      do { if (p >= buf.length) return; b = buf[p++]; len |= (b & 127) << k; k += 7; } while (b & 128);
      if (buf.length < p + len) return;
      const tipo = buf[0], c = buf.slice(p, p + len); buf = buf.slice(p + len);
      if (tipo >> 4 === 2) {
        if (c[1]) return ws.close();
        pronto = true; stato(true);
        ws.send(pacco(0x82, [0, 1, ...str(topic + '/+'), 0]));
      } else if (tipo >> 4 === 3) {
        const t = c[0] << 8 | c[1], nome = dec.decode(c.slice(2, 2 + t));
        try { ricevuto(nome.split('/').pop(), JSON.parse(dec.decode(c.slice(2 + t + (tipo & 6 ? 2 : 0))))); } catch {}
      } else if (tipo >> 4 === 4) { const id = c[0] << 8 | c[1]; attese.get(id)?.(); attese.delete(id); }
    }
  };
  const apri = () => {
    ws = new WebSocket('wss://broker.hivemq.com:8884/mqtt', 'mqtt'); ws.binaryType = 'arraybuffer'; buf = new Uint8Array(0);
    ws.onopen = () => { ws.send(pacco(0x10, [...str('MQTT'), 4, 2, 0, 60, ...str('v' + casuale())])); ping = setInterval(() => ws.send(new Uint8Array([0xc0, 0])), 25000); };
    ws.onmessage = e => { const n = new Uint8Array(e.data), u = new Uint8Array(buf.length + n.length); u.set(buf); u.set(n, buf.length); buf = u; leggi(); };
    ws.onclose = () => { clearInterval(ping); pronto = false; stato(false); setTimeout(apri, 3000); };
  };
  apri();
  return {
    invia: dati => new Promise((ok, no) => {
      if (!pronto) return no(Error('non collegato'));
      const id = ++num; attese.set(id, ok);
      ws.send(pacco(0x33, [...str(topic + '/' + casuale()), id >> 8, id & 255, ...enc.encode(JSON.stringify(dati))]));
      setTimeout(() => { if (attese.delete(id)) no(Error('nessuna conferma')); }, 10000);
    })
  };
}
if (typeof module !== 'undefined') module.exports = bacheca;
