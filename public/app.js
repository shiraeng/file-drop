const $ = (id) => document.getElementById(id);
const CHUNK = 16 * 1024;
const MAX_SIZE = 500 * 1024 * 1024; // הקובץ נאסף בזיכרון של המכשיר המקבל
const ICE = { iceServers: [{ urls: 'stun:stun.l.google.com:19302' }] };

let code, token, pc, events, channel;
let incoming = null;

const status = (text) => { $('status').textContent = text; };
const show = (id) => ['home', 'waiting', 'send'].forEach((s) => { $(s).hidden = s !== id; });

async function api(path, body) {
  const res = await fetch(path, { method: 'POST', body: JSON.stringify(body ?? {}) });
  if (!res.ok) throw new Error(res.status);
  return res.json();
}

const signal = (data) => api('/api/signal', { code, token, data });

function connect(isSender) {
  pc = new RTCPeerConnection(ICE);
  pc.onicecandidate = (e) => e.candidate && signal({ candidate: e.candidate }).catch(() => {});
  pc.onconnectionstatechange = () => {
    if (pc.connectionState === 'failed') status('החיבור הישיר נכשל. נסו כששני המכשירים באותה רשת.');
  };

  const pending = [];
  let chain = Promise.resolve();
  const handle = async (msg) => {
    if (msg.type === 'joined') { status('המכשיר השני התחבר, יוצר חיבור ישיר...'); return; }
    const { description, candidate } = msg.data;
    if (description) {
      await pc.setRemoteDescription(description);
      for (const c of pending.splice(0)) await pc.addIceCandidate(c);
      if (description.type === 'offer') {
        await pc.setLocalDescription(await pc.createAnswer());
        await signal({ description: pc.localDescription });
      }
    } else if (candidate) {
      if (pc.remoteDescription) await pc.addIceCandidate(candidate);
      else pending.push(candidate);
    }
  };

  events = new EventSource(`/api/events?code=${code}&token=${token}`);
  events.onmessage = (e) => {
    chain = chain.then(() => handle(JSON.parse(e.data))).catch(() => status('שגיאה בחיבור. התחילו מחדש.'));
  };

  if (isSender) {
    setupChannel(pc.createDataChannel('files'), true);
    pc.createOffer()
      .then((offer) => pc.setLocalDescription(offer))
      .then(() => signal({ description: pc.localDescription }))
      .catch(() => status('שגיאה בחיבור. התחילו מחדש.'));
  } else {
    pc.ondatachannel = (e) => setupChannel(e.channel, false);
  }
}

function setupChannel(ch, isSender) {
  channel = ch;
  ch.binaryType = 'arraybuffer';
  ch.onopen = () => {
    events.close();
    show(isSender ? 'send' : null);
    status(isSender ? 'מחובר. בחרו קבצים לשליחה.' : 'מחובר. ממתין לקבצים...');
  };
  ch.onclose = () => { show(null); status('החיבור נסגר.'); };
  if (!isSender) ch.onmessage = (e) => receive(e.data);
}

function addItem(text, blob, name) {
  const li = document.createElement('li');
  if (blob) {
    const a = document.createElement('a');
    a.href = URL.createObjectURL(blob);
    a.download = name;
    a.textContent = `הורדה: ${name}`;
    li.append(a);
  } else li.textContent = text;
  $('list').append(li);
}

function progress(done, total) {
  $('progress').hidden = done >= total;
  $('progress').value = total ? done / total : 1;
}

function receive(data) {
  if (typeof data === 'string') {
    const meta = JSON.parse(data);
    if (meta.size > MAX_SIZE) return channel.close();
    incoming = { ...meta, parts: [], got: 0 };
  } else if (incoming) {
    incoming.parts.push(data);
    incoming.got += data.byteLength;
  }
  if (!incoming) return;
  if (incoming.got > incoming.size) return channel.close();
  progress(incoming.got, incoming.size);
  status(`מקבל: ${incoming.name}`);
  if (incoming.got === incoming.size) {
    addItem('', new Blob(incoming.parts, { type: incoming.mime }), incoming.name);
    status('הקובץ התקבל.');
    incoming = null;
  }
}

const drained = () => new Promise((resolve, reject) => {
  if (channel.readyState !== 'open') return reject(new Error('closed'));
  channel.addEventListener('bufferedamountlow', resolve, { once: true });
  channel.addEventListener('close', () => reject(new Error('closed')), { once: true });
});

async function sendFile(file) {
  if (file.size > MAX_SIZE) return addItem(`${file.name}: גדול מ-500MB ולא נשלח`);
  channel.bufferedAmountLowThreshold = 256 * 1024;
  channel.send(JSON.stringify({ name: file.name, size: file.size, mime: file.type }));
  for (let offset = 0; offset < file.size; offset += CHUNK) {
    const buf = await file.slice(offset, offset + CHUNK).arrayBuffer();
    if (channel.bufferedAmount > 1024 * 1024) await drained();
    channel.send(buf);
    progress(offset + buf.byteLength, file.size);
  }
  addItem(`נשלח: ${file.name}`);
}

let queue = Promise.resolve();
$('files').onchange = (e) => {
  const files = [...e.target.files];
  e.target.value = '';
  for (const f of files) {
    queue = queue.then(() => sendFile(f)).then(() => status('השליחה הסתיימה.'))
      .catch(() => status('השליחה נכשלה.'));
  }
};

$('receive').onclick = async () => {
  try {
    ({ code, token } = await api('/api/rooms'));
    $('shown').textContent = code;
    show('waiting');
    $('reset').hidden = false;
    status('הקוד תקף ל-10 דקות.');
    connect(false);
  } catch { status('לא הצלחנו ליצור קוד. נסו שוב.'); }
};

$('join').onsubmit = async (e) => {
  e.preventDefault();
  try {
    code = $('code').value;
    ({ token } = await api('/api/join', { code }));
    show(null);
    $('reset').hidden = false;
    status('מתחבר...');
    connect(true);
  } catch (err) {
    status(err.message === '429' ? 'יותר מדי ניסיונות. המתינו דקה.' : 'הקוד לא נמצא.');
  }
};

$('reset').onclick = () => location.reload();
