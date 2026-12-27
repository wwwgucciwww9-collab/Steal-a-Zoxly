'use strict';

// Небольшой WebSocket-сервер на встроенных модулях Node.js.
// Поддерживает текстовые сообщения, ping/pong, close и фрагментацию.
// Этого достаточно для JSON-пакетов игры; внешние npm-зависимости не нужны.
const crypto = require('crypto');
const { EventEmitter } = require('events');

const OPEN = 1;
const CLOSING = 2;
const CLOSED = 3;
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

function frame(opcode, payload) {
  payload = Buffer.isBuffer(payload) ? payload : Buffer.from(payload || '');
  const n = payload.length;
  let header;
  if (n < 126) {
    header = Buffer.from([0x80 | opcode, n]);
  } else if (n <= 0xffff) {
    header = Buffer.allocUnsafe(4);
    header[0] = 0x80 | opcode;
    header[1] = 126;
    header.writeUInt16BE(n, 2);
  } else {
    header = Buffer.allocUnsafe(10);
    header[0] = 0x80 | opcode;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(n), 2);
  }
  return Buffer.concat([header, payload]);
}

class WebSocketConnection extends EventEmitter {
  constructor(socket, head, maxPayload) {
    super();
    this.socket = socket;
    this.readyState = OPEN;
    this.maxPayload = maxPayload;
    this.buffer = Buffer.alloc(0);
    this.fragmentOpcode = 0;
    this.fragments = [];
    this.fragmentBytes = 0;
    this.closedEmitted = false;

    socket.on('data', chunk => this._consume(chunk));
    socket.on('error', err => { this.emit('error', err); this._finish(); });
    socket.on('end', () => this._finish());
    socket.on('close', () => this._finish());
    if (head && head.length) this._consume(head);
  }

  send(data) {
    if (this.readyState !== OPEN) return false;
    const payload = Buffer.isBuffer(data) ? data : Buffer.from(String(data));
    if (payload.length > this.maxPayload) throw new Error('WebSocket message too large');
    return this.socket.write(frame(1, payload));
  }

  close(code = 1000, reason = '') {
    if (this.readyState !== OPEN) return;
    this.readyState = CLOSING;
    const text = Buffer.from(String(reason));
    const safeText = text.length > 123 ? text.subarray(0, 123) : text;
    const payload = Buffer.alloc(2 + safeText.length);
    payload.writeUInt16BE(code, 0);
    safeText.copy(payload, 2);
    try { this.socket.write(frame(8, payload), () => this.socket.end()); }
    catch (_) { this.socket.destroy(); }
    const timer = setTimeout(() => this.socket.destroy(), 1000);
    if (timer.unref) timer.unref();
  }

  _protocolError(code = 1002, message = 'WebSocket protocol error') {
    this.close(code, message);
    this.socket.end();
  }

  _consume(chunk) {
    if (this.readyState === CLOSED) return;
    this.buffer = this.buffer.length ? Buffer.concat([this.buffer, chunk]) : chunk;
    while (this.buffer.length >= 2) {
      const b0 = this.buffer[0];
      const b1 = this.buffer[1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      if ((b0 & 0x70) !== 0 || !masked) return this._protocolError();

      let length = b1 & 0x7f;
      let offset = 2;
      if (length === 126) {
        if (this.buffer.length < 4) return;
        length = this.buffer.readUInt16BE(2);
        offset = 4;
      } else if (length === 127) {
        if (this.buffer.length < 10) return;
        const big = this.buffer.readBigUInt64BE(2);
        if (big > BigInt(this.maxPayload)) return this._protocolError(1009, 'Message too large');
        length = Number(big);
        offset = 10;
      }
      const control = opcode >= 8;
      if (length > this.maxPayload || (control && (!fin || length > 125))) return this._protocolError(length > this.maxPayload ? 1009 : 1002, 'Invalid frame');
      if (this.buffer.length < offset + 4 + length) return;
      const mask = this.buffer.subarray(offset, offset + 4);
      offset += 4;
      const payload = Buffer.from(this.buffer.subarray(offset, offset + length));
      this.buffer = this.buffer.subarray(offset + length);
      for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3];

      if (opcode === 8) {
        if (this.readyState === OPEN) {
          this.readyState = CLOSING;
          this.socket.write(frame(8, payload), () => this.socket.end());
        }
        this._finish();
        return;
      }
      if (opcode === 9) { if (this.readyState === OPEN) this.socket.write(frame(10, payload)); continue; }
      if (opcode === 10) continue;
      if (opcode === 1 || opcode === 2) {
        if (this.fragmentOpcode) return this._protocolError();
        if (fin) { this.emit('message', payload); continue; }
        this.fragmentOpcode = opcode;
        this.fragments = [payload];
        this.fragmentBytes = payload.length;
        continue;
      }
      if (opcode === 0) {
        if (!this.fragmentOpcode) return this._protocolError();
        this.fragmentBytes += payload.length;
        if (this.fragmentBytes > this.maxPayload) return this._protocolError(1009, 'Message too large');
        this.fragments.push(payload);
        if (fin) {
          const complete = Buffer.concat(this.fragments, this.fragmentBytes);
          this.fragmentOpcode = 0;
          this.fragments = [];
          this.fragmentBytes = 0;
          this.emit('message', complete);
        }
        continue;
      }
      return this._protocolError();
    }
  }

  _finish() {
    if (this.closedEmitted) return;
    this.closedEmitted = true;
    this.readyState = CLOSED;
    this.emit('close');
  }
}

class WebSocketServer extends EventEmitter {
  constructor(options = {}) {
    super();
    this.maxPayload = Number(options.maxPayload) || 16 * 1024;
  }

  handleUpgrade(req, socket, head, callback) {
    const key = req.headers['sec-websocket-key'];
    const upgrade = String(req.headers.upgrade || '').toLowerCase();
    const connection = String(req.headers.connection || '').toLowerCase();
    if (req.method !== 'GET' || upgrade !== 'websocket' || !connection.includes('upgrade') || !key || req.headers['sec-websocket-version'] !== '13') {
      socket.write('HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n');
      socket.destroy();
      return;
    }
    const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
    socket.write([
      'HTTP/1.1 101 Switching Protocols',
      'Upgrade: websocket',
      'Connection: Upgrade',
      'Sec-WebSocket-Accept: ' + accept,
      '\r\n'
    ].join('\r\n'));
    const ws = new WebSocketConnection(socket, head, this.maxPayload);
    callback(ws);
  }
}

module.exports = { WebSocketServer, WebSocket: { OPEN, CLOSING, CLOSED } };
