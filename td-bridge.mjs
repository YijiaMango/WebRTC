#!/usr/bin/env node
/**
 * MQTT → 本機 WebSocket :9988
 * TD WebSocket DAT（Client）連 127.0.0.1:9988
 * Web Render 只開 ground.html?auto=1 看畫面即可
 */
import http from 'node:http';
import { WebSocketServer } from 'ws';
import mqtt from 'mqtt';

const WS_PORT = Number(process.env.TD_WS_PORT || 9988);
const MQTT_URL = process.env.MQTT_URL || 'wss://broker.emqx.io:8084/mqtt';
const TOPIC = process.env.TOPIC || 'yijia/sensorhub/#';

const clients = new Set();
const server = http.createServer((_req, res) => {
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  res.end(`Yijia sensor TD bridge\nws://127.0.0.1:${WS_PORT}\nmqtt ${TOPIC}\nclients ${clients.size}\n`);
});
const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  clients.add(ws);
  ws.send(JSON.stringify({ v: 1, kind: 'bridge', event: 'hello', ts: Date.now() }));
  ws.on('close', () => clients.delete(ws));
});

function fanout(obj) {
  const line = typeof obj === 'string' ? obj : JSON.stringify(obj);
  for (const ws of clients) {
    if (ws.readyState === 1) {
      try { ws.send(line); } catch (_) {}
    }
  }
}

const mq = mqtt.connect(MQTT_URL, {
  clientId: 'td_bridge_' + Math.random().toString(16).slice(2, 10),
  clean: true,
  reconnectPeriod: 2000
});

mq.on('connect', () => {
  console.log('[mqtt] connected', MQTT_URL);
  mq.subscribe(TOPIC, { qos: 0 });
});
mq.on('message', (topic, buf) => {
  let msg;
  try { msg = JSON.parse(buf.toString()); } catch { return; }
  if (!msg || typeof msg !== 'object') return;
  if (msg.kind === 'bye' || msg.online === false) {
    fanout({ v: 1, kind: 'device-offline', deviceId: msg.deviceId, ts: Date.now(), topic });
    return;
  }
  if (/\/presence\//.test(topic) && msg.kind !== 'telemetry') return;
  fanout({
    v: 1,
    kind: 'device',
    topic,
    deviceId: msg.deviceId,
    label: msg.label,
    ts: msg.ts || Date.now(),
    live: msg.live || null,
    data: msg.data || null,
    device: msg.device || null
  });
});
mq.on('error', (e) => console.error('[mqtt]', e.message || e));

server.listen(WS_PORT, '127.0.0.1', () => {
  console.log(`[ws] listening ws://127.0.0.1:${WS_PORT}`);
  console.log('[td] WebSocket DAT → Active On / 127.0.0.1 /', WS_PORT, '(Client)');
});
