"""
貼進 Script DAT 的 callbacks（例如 paho_mqtt_callbacks）。
零 pip。背景執行緒只收 MQTT；寫 Table 一律在 onCook（主執行緒）。
DNS 若被 TD 卡住，改走 HTTPS DoH 解析。
"""

import json
import socket
import ssl
import struct
import threading
import hashlib
import base64
import os
import urllib.request
import concurrent.futures

TOPIC = b'yijia/sensorhub/#'
TABLE_NAME = 'sensor_in'
HOST = 'broker.emqx.io'
PORT = 8084
PATH = '/mqtt'

_thread = None
_sock = None
_lock = threading.Lock()
_latest = {}
_dirty = False
_error = ''
_status = 'init'
_stage = ''


def _set(status=None, stage=None, error=None):
	global _status, _stage, _error
	with _lock:
		if status is not None:
			_status = status
		if stage is not None:
			_stage = stage
		if error is not None:
			_error = error


def _table(scriptOp):
	t = scriptOp.parent().op(TABLE_NAME)
	if t is None:
		t = scriptOp.parent().create(tableDAT, TABLE_NAME)
	return t


def _pick_aspect(pack):
	if not isinstance(pack, dict):
		return {}
	data = pack.get('data') if isinstance(pack.get('data'), dict) else {}
	device = pack.get('device') if isinstance(pack.get('device'), dict) else {}
	aspect = data.get('aspect') or device.get('aspect') or data.get('screen') or device.get('screen') or pack.get('aspect') or {}
	if not isinstance(aspect, dict):
		aspect = {}
	cam = data.get('camera') or pack.get('camera') or {}
	if not isinstance(cam, dict):
		cam = {}
	return {
		'aspect': aspect.get('label') or pack.get('aspectLabel') or '',
		'orient': aspect.get('orientation') or pack.get('orientation') or '',
		'screenW': aspect.get('width') if aspect.get('width') is not None else pack.get('screenW', ''),
		'screenH': aspect.get('height') if aspect.get('height') is not None else pack.get('screenH', ''),
		'camW': cam.get('width') if cam.get('width') is not None else pack.get('camW', ''),
		'camH': cam.get('height') if cam.get('height') is not None else pack.get('camH', ''),
		'ratio': aspect.get('ratio') if aspect.get('ratio') is not None else '',
	}


def _flush_table(scriptOp):
	global _dirty
	with _lock:
		if not _dirty:
			return
		rows = [(k, dict(v)) for k, v in _latest.items()]
		_dirty = False
	t = _table(scriptOp)
	t.clear()
	t.appendRow(['deviceId', 'label', 'ts', 'aspect', 'orient', 'screenW', 'screenH', 'camW', 'camH', 'ratio', 'json'])
	for did, pack in rows:
		meta = _pick_aspect(pack)
		t.appendRow([
			did,
			pack.get('label', ''),
			str(pack.get('ts', '')),
			str(meta.get('aspect', '')),
			str(meta.get('orient', '')),
			str(meta.get('screenW', '')),
			str(meta.get('screenH', '')),
			str(meta.get('camW', '')),
			str(meta.get('camH', '')),
			str(meta.get('ratio', '')),
			json.dumps(pack, ensure_ascii=False)
		])


def _apply_msg(topic, payload):
	global _dirty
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
		_dirty = True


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
	if opcode == 0x9:
		_ws_send(sock, payload, opcode=0xA)
		return _ws_recv(sock)
	return opcode, payload


def _mqtt_encode_str(s):
	if isinstance(s, str):
		s = s.encode('utf-8')
	return struct.pack('!H', len(s)) + s


def _mqtt_connect_packet(client_id):
	payload = _mqtt_encode_str(client_id)
	vh = b'\x00\x04MQTT\x04' + bytes([0x02]) + struct.pack('!H', 30)
	remaining = len(vh) + len(payload)
	return bytes([0x10, remaining]) + vh + payload


def _mqtt_subscribe_packet(topic, packet_id=1):
	payload = struct.pack('!H', packet_id) + _mqtt_encode_str(topic) + bytes([0])
	return bytes([0x82, len(payload)]) + payload


def _mqtt_ping():
	return b'\xC0\x00'


def _parse_mqtt_publish(buf):
	if not buf or (buf[0] >> 4) != 3:
		return None, buf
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
	qos = (buf[0] >> 1) & 0x03
	pos = 2 + tlen
	if qos:
		pos += 2
	return (topic, body[pos:]), rest


def _consume_one(buf):
	if not buf:
		return buf
	mul = 1
	rl = 0
	i = 1
	while i < len(buf):
		byte = buf[i]
		i += 1
		rl += (byte & 127) * mul
		mul *= 128
		if byte < 128:
			break
	else:
		return buf
	if i + rl > len(buf):
		return buf
	return buf[i + rl:]


def _close_sock():
	global _sock
	s = _sock
	_sock = None
	if s:
		try:
			s.close()
		except Exception:
			pass


def _resolve_host():
	# 1) 系統 DNS（限時）  2) 失敗改 Cloudflare DoH（HTTPS，TD 通常放行）
	_set(stage='dns')
	try:
		with concurrent.futures.ThreadPoolExecutor(max_workers=1) as ex:
			fut = ex.submit(socket.getaddrinfo, HOST, PORT, 0, socket.SOCK_STREAM)
			return fut.result(timeout=4)
	except Exception as e1:
		_set(stage='dns-doh')
		try:
			url = 'https://cloudflare-dns.com/dns-query?name=%s&type=A' % HOST
			req = urllib.request.Request(url, headers={'accept': 'application/dns-json'})
			with urllib.request.urlopen(req, timeout=6) as resp:
				data = json.loads(resp.read().decode('utf-8'))
			ips = [a['data'] for a in data.get('Answer', []) if a.get('type') == 1]
			if not ips:
				raise ConnectionError('DoH 無 A 記錄')
			# 組成 getaddrinfo 類似結構
			out = []
			for ip in ips:
				out.append((socket.AF_INET, socket.SOCK_STREAM, 0, '', (ip, PORT)))
			return out
		except Exception as e2:
			raise ConnectionError(
				'dns fail: %s | doh: %s | 請開 Preferences→Privacy 允許 Python 網路' % (e1, e2)
			)


def _tcp_connect():
	infos = _resolve_host()
	last = None
	for fam, stype, proto, _canon, sockaddr in infos:
		s = socket.socket(fam, stype, proto)
		s.settimeout(6)
		try:
			_set(stage='tcp')
			s.connect(sockaddr)
			return s
		except Exception as e:
			last = e
			try:
				s.close()
			except Exception:
				pass
	raise ConnectionError('tcp fail: %s' % last)


def _run(_scriptOp_unused):
	global _sock
	client_id = 'td_' + hashlib.md5(os.urandom(8)).hexdigest()[:8]
	try:
		_set('connecting', 'start', '')
		raw = _tcp_connect()
		raw.settimeout(8)
		_set(stage='tls')
		ctx = ssl.create_default_context()
		try:
			sock = ctx.wrap_socket(raw, server_hostname=HOST)
		except Exception:
			_set(stage='tls-insecure')
			try:
				raw.close()
			except Exception:
				pass
			raw2 = _tcp_connect()
			raw2.settimeout(8)
			ctx2 = ssl._create_unverified_context()
			sock = ctx2.wrap_socket(raw2, server_hostname=HOST)
		_sock = sock
		sock.settimeout(8)
		_set(stage='ws')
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
		hdr = b''
		while b'\r\n\r\n' not in hdr:
			chunk = sock.recv(4096)
			if not chunk:
				raise ConnectionError('ws header closed')
			hdr += chunk
		if b'101' not in hdr.split(b'\r\n', 1)[0]:
			raise ConnectionError('ws fail: ' + hdr[:100].decode('latin1', 'ignore'))
		_set(stage='mqtt-connect')
		_ws_send(sock, _mqtt_connect_packet(client_id))
		_op, payload = _ws_recv(sock)
		if not payload or payload[0] != 0x20:
			raise ConnectionError('bad CONNACK ' + (payload[:8].hex() if payload else ''))
		_set(stage='mqtt-sub')
		_ws_send(sock, _mqtt_subscribe_packet(TOPIC))
		_set('run', 'ok', '')
		print('[sensor] MQTT OK →', TOPIC.decode())
		buf = b''
		sock.settimeout(20.0)
		while True:
			try:
				_op, chunk = _ws_recv(sock)
			except socket.timeout:
				_ws_send(sock, _mqtt_ping())
				continue
			if _op not in (0x1, 0x2):
				continue
			buf += chunk
			while buf:
				ptype = buf[0] >> 4
				if ptype == 3:
					parsed, buf2 = _parse_mqtt_publish(buf)
					if not parsed:
						break
					buf = buf2
					_apply_msg(parsed[0], parsed[1])
				else:
					nb = _consume_one(buf)
					if nb is buf:
						break
					buf = nb
	except Exception as e:
		_set('stop', _stage, str(e))
		print('[sensor] error@', _stage, e)
	finally:
		_close_sock()


def _ensure_thread(scriptOp):
	global _thread
	if _thread and _thread.is_alive():
		return
	_set('connecting', 'start', '')
	_thread = threading.Thread(target=_run, args=(scriptOp,), daemon=True)
	_thread.start()


def onSetupParameters(scriptOp):
	page = scriptOp.appendCustomPage('Sensor')
	p = page.appendPulse('Restart')
	p[0].label = 'Restart MQTT'
	return


def onPulse(par):
	global _thread
	if par.name != 'Restart':
		return
	_close_sock()
	_thread = None
	_ensure_thread(par.owner)
	return


def onCook(scriptOp):
	_ensure_thread(scriptOp)
	_flush_table(scriptOp)
	with _lock:
		n = len(_latest)
		st = _status
		stage = _stage
		err = _error
	scriptOp.clear()
	scriptOp.appendRow(['status', 'stage', 'devices', 'error'])
	scriptOp.appendRow([st, stage, n, err])
	return
