"""
貼進 Script DAT 的 callbacks（例如 paho_mqtt_callbacks）

本機握手（Web → TD）:
1. 這個 Script 開 WebSocket Server：ws://127.0.0.1:9988
2. Web Render 開：https://yijiamango.github.io/WebRTC/ground.html?auto=1
3. ground 連上 9988，把手機資料轉進 TD
4. Table「sensor_in」= 各設備最新 JSON

參數 Pulse「Restart Server」可重開。
"""

import json
import socket
import struct
import threading
import hashlib
import base64

PORT = 9988
TABLE_NAME = 'sensor_in'

_thread = None
_server = None
_lock = threading.Lock()
_latest = {}
_dirty = False
_status = 'init'
_stage = ''
_error = ''
_clients = 0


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


def _flush_table(scriptOp):
	global _dirty
	with _lock:
		if not _dirty:
			return
		rows = [(k, dict(v)) for k, v in _latest.items()]
		_dirty = False
	t = _table(scriptOp)
	t.clear()
	t.appendRow(['deviceId', 'label', 'ts', 'json'])
	for did, pack in rows:
		t.appendRow([
			did,
			pack.get('label', ''),
			str(pack.get('ts', '')),
			json.dumps(pack, ensure_ascii=False)
		])


def _ingest(obj):
	global _dirty
	if not isinstance(obj, dict):
		return
	did = obj.get('deviceId')
	if not did:
		return
	did = str(did)
	with _lock:
		if obj.get('kind') in ('device-offline', 'bye') or obj.get('online') is False:
			_latest.pop(did, None)
		else:
			_latest[did] = obj
		_dirty = True


def _recv_exact(conn, n):
	buf = b''
	while len(buf) < n:
		chunk = conn.recv(n - len(buf))
		if not chunk:
			raise ConnectionError('closed')
		buf += chunk
	return buf


def _ws_accept_key(key):
	guid = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11'
	digest = hashlib.sha1((key + guid).encode('ascii')).digest()
	return base64.b64encode(digest).decode('ascii')


def _ws_handshake(conn):
	data = b''
	while b'\r\n\r\n' not in data:
		chunk = conn.recv(4096)
		if not chunk:
			raise ConnectionError('handshake closed')
		data += chunk
	key = None
	for line in data.decode('latin1', 'ignore').split('\r\n'):
		if line.lower().startswith('sec-websocket-key:'):
			key = line.split(':', 1)[1].strip()
			break
	if not key:
		raise ConnectionError('no ws key')
	accept = _ws_accept_key(key)
	resp = (
		'HTTP/1.1 101 Switching Protocols\r\n'
		'Upgrade: websocket\r\n'
		'Connection: Upgrade\r\n'
		'Sec-WebSocket-Accept: %s\r\n'
		'\r\n' % accept
	)
	conn.sendall(resp.encode('ascii'))


def _ws_recv_msg(conn):
	h1 = _recv_exact(conn, 2)
	opcode = h1[0] & 0x0F
	masked = (h1[1] & 0x80) != 0
	ln = h1[1] & 0x7F
	if ln == 126:
		ln = struct.unpack('!H', _recv_exact(conn, 2))[0]
	elif ln == 127:
		ln = struct.unpack('!Q', _recv_exact(conn, 8))[0]
	mask = _recv_exact(conn, 4) if masked else b''
	payload = _recv_exact(conn, ln)
	if masked:
		payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
	if opcode == 0x8:
		raise ConnectionError('ws close')
	if opcode == 0x9:
		conn.sendall(bytes([0x8A, len(payload)]) + payload)
		return _ws_recv_msg(conn)
	return opcode, payload


def _client_loop(conn, addr):
	global _clients
	with _lock:
		_clients += 1
	try:
		conn.settimeout(120)
		_ws_handshake(conn)
		print('[td-ws] client', addr)
		while True:
			op, payload = _ws_recv_msg(conn)
			if op not in (0x1, 0x2):
				continue
			text = payload.decode('utf-8', 'ignore').strip()
			if not text:
				continue
			for line in text.splitlines():
				line = line.strip()
				if not line:
					continue
				try:
					_ingest(json.loads(line))
				except Exception:
					pass
	except Exception as e:
		print('[td-ws] client end', addr, e)
	finally:
		try:
			conn.close()
		except Exception:
			pass
		with _lock:
			_clients = max(0, _clients - 1)


def _server_loop():
	global _server
	try:
		_set('connecting', 'bind', '')
		srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
		srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
		srv.bind(('127.0.0.1', PORT))
		srv.listen(8)
		srv.settimeout(1.0)
		_server = srv
		_set('run', 'listen:%d' % PORT, '')
		print('[td-ws] listening ws://127.0.0.1:%d' % PORT)
		while True:
			try:
				conn, addr = srv.accept()
			except socket.timeout:
				continue
			except OSError:
				break
			threading.Thread(target=_client_loop, args=(conn, addr), daemon=True).start()
	except Exception as e:
		_set('stop', _stage, str(e))
		print('[td-ws] server error', e)
	finally:
		try:
			if _server:
				_server.close()
		except Exception:
			pass
		_server = None


def _stop_server():
	global _thread, _server
	s = _server
	_server = None
	if s:
		try:
			s.close()
		except Exception:
			pass
	_thread = None


def _ensure_thread(scriptOp):
	global _thread
	if _thread and _thread.is_alive():
		return
	_set('connecting', 'start', '')
	_thread = threading.Thread(target=_server_loop, daemon=True)
	_thread.start()


def onSetupParameters(scriptOp):
	page = scriptOp.appendCustomPage('Sensor')
	p = page.appendPulse('Restart')
	p[0].label = 'Restart Server'
	return


def onPulse(par):
	if par.name != 'Restart':
		return
	_stop_server()
	_ensure_thread(par.owner)
	return


def onCook(scriptOp):
	_ensure_thread(scriptOp)
	_flush_table(scriptOp)
	with _lock:
		st, stage, err, n, c = _status, _stage, _error, len(_latest), _clients
	scriptOp.clear()
	scriptOp.appendRow(['status', 'stage', 'clients', 'devices', 'error'])
	scriptOp.appendRow([st, stage, c, n, err])
	return
