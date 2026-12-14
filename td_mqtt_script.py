"""
貼進 Script DAT callbacks — 純 TD，不用 bat

自動:
- WebSocket Server  ws://127.0.0.1:9988  ← ground 轉發感測
- HTTP Server       http://127.0.0.1:8000/ground.html?auto=1  ← Web Render 開這個

Web Render URL:
  http://127.0.0.1:8000/ground.html?auto=1
"""

import json
import socket
import struct
import threading
import hashlib
import base64
import os
import urllib.request

WS_PORT = 9988
HTTP_PORT = 8000
TABLE_NAME = 'sensor_in'
GROUND_URL = 'https://yijiamango.github.io/WebRTC/ground.html'
MQTT_JS_URL = 'https://unpkg.com/mqtt@5.10.4/dist/mqtt.min.js'

_lock = threading.Lock()
_latest = {}
_dirty = False
_status = 'init'
_stage = ''
_error = ''
_clients = 0
_ws_server = None
_http_server = None
_accept_thread = None
_http_thread = None
_ground_html = None
_mqtt_js = None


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


def _local_cands(name):
	cands = []
	try:
		cands.append(os.path.join(project.folder, name))
	except Exception:
		pass
	try:
		if '__file__' in dir():
			cands.append(os.path.join(os.path.dirname(__file__), name))
	except Exception:
		pass
	cands.append(r'd:\MyMEGA\yijiacccsss@gmail.com\#WebPage\Innerpage_SaaS\APP\WebRTC\%s' % name)
	return [p for p in cands if p]


def _load_ground_html():
	global _ground_html
	if _ground_html:
		return _ground_html
	for p in _local_cands('ground.html'):
		if os.path.isfile(p):
			with open(p, 'rb') as f:
				_ground_html = f.read()
			print('[td] ground from file', p)
			return _ground_html
	req = urllib.request.Request(GROUND_URL, headers={'User-Agent': 'TouchDesigner'})
	with urllib.request.urlopen(req, timeout=12) as r:
		_ground_html = r.read()
	print('[td] ground fetched', GROUND_URL)
	return _ground_html


def _load_mqtt_js():
	global _mqtt_js
	if _mqtt_js:
		return _mqtt_js
	for p in _local_cands('mqtt.min.js'):
		if os.path.isfile(p):
			with open(p, 'rb') as f:
				_mqtt_js = f.read()
			print('[td] mqtt.js from file', p)
			return _mqtt_js
	req = urllib.request.Request(MQTT_JS_URL, headers={'User-Agent': 'TouchDesigner'})
	with urllib.request.urlopen(req, timeout=20) as r:
		_mqtt_js = r.read()
	print('[td] mqtt.js fetched', MQTT_JS_URL)
	return _mqtt_js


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


def _accept_loop(srv):
	while True:
		try:
			conn, addr = srv.accept()
		except socket.timeout:
			continue
		except OSError:
			break
		threading.Thread(target=_client_loop, args=(conn, addr), daemon=True).start()


def _http_handle(conn):
	try:
		conn.settimeout(10)
		req = b''
		while b'\r\n\r\n' not in req:
			chunk = conn.recv(4096)
			if not chunk:
				return
			req += chunk
		line = req.split(b'\r\n', 1)[0].decode('latin1', 'ignore')
		parts = line.split(' ')
		path = parts[1] if len(parts) > 1 else '/'
		path = path.split('?', 1)[0]
		if path.startswith('/mqtt') and path.endswith('.js'):
			body = _load_mqtt_js()
			ctype = 'application/javascript; charset=utf-8'
		elif path.startswith('/ground') or path == '/' or path.startswith('/index'):
			body = _load_ground_html()
			ctype = 'text/html; charset=utf-8'
		else:
			msg = b'use /ground.html?auto=1'
			hdr = (
				'HTTP/1.1 404 Not Found\r\n'
				'Content-Type: text/plain\r\n'
				'Content-Length: %d\r\n'
				'Connection: close\r\n'
				'\r\n' % len(msg)
			).encode('ascii')
			conn.sendall(hdr + msg)
			return
		hdr = (
			'HTTP/1.1 200 OK\r\n'
			'Content-Type: %s\r\n'
			'Cache-Control: no-store\r\n'
			'Content-Length: %d\r\n'
			'Connection: close\r\n'
			'\r\n' % (ctype, len(body))
		).encode('ascii')
		conn.sendall(hdr + body)
	except Exception as e:
		print('[td-http]', e)
	finally:
		try:
			conn.close()
		except Exception:
			pass


def _http_loop(srv):
	while True:
		try:
			conn, _addr = srv.accept()
		except socket.timeout:
			continue
		except OSError:
			break
		threading.Thread(target=_http_handle, args=(conn,), daemon=True).start()


def _start_servers():
	global _ws_server, _http_server, _accept_thread, _http_thread
	# WS
	if _ws_server is None:
		_set('connecting', 'ws-bind', '')
		try:
			srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
			srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
			srv.bind(('127.0.0.1', WS_PORT))
			srv.listen(8)
			srv.settimeout(0.5)
			_ws_server = srv
			_accept_thread = threading.Thread(target=_accept_loop, args=(srv,), daemon=True)
			_accept_thread.start()
			print('[td] WS listen', WS_PORT)
		except Exception as e:
			_set('stop', 'ws-bind', str(e))
			print('[td] WS bind fail', e)
			return
	# HTTP
	if _http_server is None:
		_set(stage='http-bind')
		try:
			hs = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
			hs.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
			hs.bind(('127.0.0.1', HTTP_PORT))
			hs.listen(8)
			hs.settimeout(0.5)
			_http_server = hs
			_http_thread = threading.Thread(target=_http_loop, args=(hs,), daemon=True)
			_http_thread.start()
			print('[td] HTTP listen', HTTP_PORT)
		except Exception as e:
			_set('stop', 'http-bind', str(e))
			print('[td] HTTP bind fail', e)
			return
	# preload assets (may download)
	try:
		_set(stage='ground')
		_load_ground_html()
		_load_mqtt_js()
	except Exception as e:
		_set(stage='ground-fail', error=str(e))
		print('[td] asset load fail', e)
	_set('run', 'ws:%d http:%d' % (WS_PORT, HTTP_PORT), '')


def _stop_servers():
	global _ws_server, _http_server, _accept_thread, _http_thread, _ground_html, _mqtt_js
	for s in (_ws_server, _http_server):
		if s:
			try:
				s.close()
			except Exception:
				pass
	_ws_server = None
	_http_server = None
	_accept_thread = None
	_http_thread = None
	_ground_html = None
	_mqtt_js = None
	_set('stop', 'stopped', '')


def onSetupParameters(scriptOp):
	page = scriptOp.appendCustomPage('Sensor')
	p = page.appendPulse('Restart')
	p[0].label = 'Restart Servers'
	return


def onPulse(par):
	if par.name != 'Restart':
		return
	_stop_servers()
	_start_servers()
	return


def onCook(scriptOp):
	_start_servers()
	_flush_table(scriptOp)
	with _lock:
		st, stage, err, n, c = _status, _stage, _error, len(_latest), _clients
	scriptOp.clear()
	scriptOp.appendRow(['status', 'stage', 'clients', 'devices', 'webrender', 'error'])
	scriptOp.appendRow([
		st,
		stage,
		c,
		n,
		'http://127.0.0.1:%d/ground.html?auto=1' % HTTP_PORT,
		err
	])
	return
