"""
Script DAT Callbacks — 整份貼進「script1_callbacks」
零依賴，不必 pip install。

手機 sensor.html 啟動後 → 同層 Table DAT「sensor_in」
script1 狀態列會顯示 run + 設備數（綠燈自己看 Viewer）
"""

import json
import socket
import ssl
import struct
import threading
import hashlib
import base64
import os

TOPIC = b'yijia/sensorhub/#'
TABLE_NAME = 'sensor_in'
HOST = 'broker.emqx.io'
PORT = 8084
PATH = '/mqtt'

_thread = None
_lock = threading.Lock()
_latest = {}
_error = ''
_status = 'init'


def _table(scriptOp):
	t = scriptOp.parent().op(TABLE_NAME)
	if t is None:
		t = scriptOp.parent().create(tableDAT, TABLE_NAME)
	return t


def _write_table(scriptOp):
	t = _table(scriptOp)
	with _lock:
		rows = list(_latest.items())
	t.clear()
	t.appendRow(['deviceId', 'label', 'ts', 'json'])
	for did, pack in rows:
		t.appendRow([
			did,
			pack.get('label', ''),
			str(pack.get('ts', '')),
			json.dumps(pack, ensure_ascii=False)
		])


def _apply_msg(scriptOp, topic, payload):
	try:
		data = json.loads(payload.decode('utf-8'))
	except Exception:
		return
	if not isinstance(data, dict) or not data.get('deviceId'):
		return
	did = str(data['deviceId'])
	topic_s = topic.decode('utf-8', 'ignore') if isinstance(topic, (bytes, bytearray)) else str(topic)
	with _lock:
		if data.get('kind') == 'bye' or data.get('online') is False:
			_latest.pop(did, None)
		elif '/presence/' in topic_s and data.get('kind') != 'telemetry':
			prev = _latest.get(did) or {'deviceId': did}
			prev['label'] = data.get('label') or prev.get('label', '')
			_latest[did] = prev
		else:
			_latest[did] = data
	try:
		_write_table(scriptOp)
	except Exception:
		pass


def _ws_key():
	return base64.b64encode(os.urandom(16)).decode('ascii')


def _recv_exact(sock, n):
	buf = b''
	while len(buf) < n:
		chunk = sock.recv(n - len(buf))
		if not chunk:
			raise ConnectionError('socket closed')
		buf += chunk
	return buf


def _ws_send(sock, data, opcode=0x2):
	# binary frame, client must mask
	mask = os.urandom(4)
	ln = len(data)
	hdr = bytes([0x80 | opcode])
	if ln < 126:
		hdr += bytes([0x80 | ln])
	elif ln < 65536:
		hdr += bytes([0x80 | 126]) + struct.pack('!H', ln)
	else:
		hdr += bytes([0x80 | 127]) + struct.pack('!Q', ln)
	masked = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
	sock.sendall(hdr + mask + masked)


def _ws_recv(sock):
	h1 = _recv_exact(sock, 2)
	opcode = h1[0] & 0x0F
	masked = (h1[1] & 0x80) != 0
	ln = h1[1] & 0x7F
	if ln == 126:
		ln = struct.unpack('!H', _recv_exact(sock, 2))[0]
	elif ln == 127:
		ln = struct.unpack('!Q', _recv_exact(sock, 8))[0]
	mask = _recv_exact(sock, 4) if masked else b''
	payload = _recv_exact(sock, ln)
	if masked:
		payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
	if opcode == 0x8:
		raise ConnectionError('ws close')
	if opcode == 0x9:  # ping → pong
		_ws_send(sock, payload, opcode=0xA)
		return _ws_recv(sock)
	return opcode, payload


def _mqtt_encode_str(s):
	if isinstance(s, str):
		s = s.encode('utf-8')
	return struct.pack('!H', len(s)) + s


def _mqtt_connect_packet(client_id):
	# MQTT 3.1.1 CONNECT
	payload = _mqtt_encode_str(client_id)
	vh = b'\x00\x04MQTT\x04' + bytes([0x02]) + struct.pack('!H', 30)  # clean session, keepalive 30
	remaining = len(vh) + len(payload)
	return bytes([0x10, remaining]) + vh + payload


def _mqtt_subscribe_packet(topic, packet_id=1):
	payload = struct.pack('!H', packet_id) + _mqtt_encode_str(topic) + bytes([0])
	return bytes([0x82, len(payload)]) + payload


def _mqtt_ping():
	return b'\xC0\x00'


def _parse_mqtt_publish(buf):
	# returns list of (topic, payload) consuming one or more? handle one packet from start
	if not buf or (buf[0] >> 4) != 3:
		return None, buf
	# remaining length
	mul = 1
	rl = 0
	i = 1
	while True:
		if i >= len(buf):
			return None, buf
		byte = buf[i]
		i += 1
		rl += (byte & 127) * mul
		mul *= 128
		if byte < 128:
			break
	if i + rl > len(buf):
		return None, buf
	body = buf[i:i + rl]
	rest = buf[i + rl:]
	tlen = struct.unpack('!H', body[0:2])[0]
	topic = body[2:2 + tlen]
	# qos 0 assumed from broker for our sub
	qos = (buf[0] >> 1) & 0x03
	pos = 2 + tlen
	if qos:
		pos += 2
	payload = body[pos:]
	return (topic, payload), rest


def _run(scriptOp):
	global _error, _status
	_status = 'connecting'
	_error = ''
	client_id = 'td_' + hashlib.md5(str(id(scriptOp)).encode()).hexdigest()[:8]
	try:
		raw = socket.create_connection((HOST, PORT), timeout=12)
		ctx = ssl.create_default_context()
		sock = ctx.wrap_socket(raw, server_hostname=HOST)
		key = _ws_key()
		req = (
			f'GET {PATH} HTTP/1.1\r\n'
			f'Host: {HOST}:{PORT}\r\n'
			'Upgrade: websocket\r\n'
			'Connection: Upgrade\r\n'
			f'Sec-WebSocket-Key: {key}\r\n'
			'Sec-WebSocket-Version: 13\r\n'
			'Sec-WebSocket-Protocol: mqtt\r\n'
			'\r\n'
		).encode('ascii')
		sock.sendall(req)
		# read HTTP response headers
		hdr = b''
		while b'\r\n\r\n' not in hdr:
			hdr += sock.recv(1)
		if b'101' not in hdr.split(b'\r\n', 1)[0]:
			raise ConnectionError('ws handshake fail: ' + hdr[:80].decode('latin1', 'ignore'))
		_ws_send(sock, _mqtt_connect_packet(client_id))
		# CONNACK
		op, payload = _ws_recv(sock)
		if not payload or payload[0] != 0x20:
			raise ConnectionError('bad CONNACK')
		_ws_send(sock, _mqtt_subscribe_packet(TOPIC))
		_status = 'run'
		print('[sensor] MQTT OK (stdlib) →', TOPIC.decode())
		buf = b''
		sock.settimeout(25.0)
		while True:
			try:
				op, chunk = _ws_recv(sock)
			except socket.timeout:
				_ws_send(sock, _mqtt_ping())
				continue
			if op != 0x2 and op != 0x1:
				continue
			buf += chunk
			while True:
				# skip non-publish / handle pingresp etc
				if not buf:
					break
				ptype = buf[0] >> 4
				if ptype == 3:
					parsed, buf = _parse_mqtt_publish(buf)
					if not parsed:
						break
					topic, payload = parsed
					_apply_msg(scriptOp, topic, payload)
				else:
					# consume one mqtt control packet
					mul = 1
					rl = 0
					i = 1
					ok = True
					while i < len(buf):
						byte = buf[i]
						i += 1
						rl += (byte & 127) * mul
						mul *= 128
						if byte < 128:
							break
					else:
						ok = False
					if not ok or i + rl > len(buf):
						break
					buf = buf[i + rl:]
	except Exception as e:
		_status = 'stop'
		_error = str(e)
		print('[sensor] error', e)


def _ensure_thread(scriptOp):
	global _thread
	if _thread and _thread.is_alive():
		return
	_thread = threading.Thread(target=_run, args=(scriptOp,), daemon=True)
	_thread.start()
	print('[sensor] started →', TABLE_NAME)


def onSetupParameters(scriptOp):
	page = scriptOp.appendCustomPage('Sensor')
	p = page.appendPulse('Restart')
	p[0].label = 'Restart MQTT'
	return


def onPulse(par):
	global _thread
	if par.name != 'Restart':
		return
	_thread = None
	_ensure_thread(par.owner)
	return


def onCook(scriptOp):
	_ensure_thread(scriptOp)
	with _lock:
		n = len(_latest)
	scriptOp.clear()
	scriptOp.appendRow(['status', 'devices', 'error'])
	alive = 1 if (_thread and _thread.is_alive() and _status == 'run') else 0
	scriptOp.appendRow(['run' if alive else _status, n, _error])
	return
