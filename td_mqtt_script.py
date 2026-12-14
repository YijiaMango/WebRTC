"""
貼進 Script DAT callbacks — 純 TD，不用 bat

自動:
- WebSocket Server  ws://127.0.0.1:9988  ← Pages ground 轉發感測
- HTTP Server       :8000  ← 只給 front/rear 滿版

輸出: sensor_num（DAT to CHOP）

唯一網址（全部 Pages）:
  https://yijiamango.github.io/WebRTC/sensor.html?edge=512
  https://yijiamango.github.io/WebRTC/ground.html?auto=1
  https://yijiamango.github.io/WebRTC/front.html
  https://yijiamango.github.io/WebRTC/rear.html
"""

import json
import socket
import struct
import threading
import hashlib
import base64
import os
import urllib.request
import copy

WS_PORT = 9988
HTTP_PORT = 8000
TABLE_NUM = 'sensor_num'
GROUND_URL = 'https://yijiamango.github.io/WebRTC/ground.html'
MQTT_JS_URL = 'https://unpkg.com/mqtt@5.10.4/dist/mqtt.min.js'

# sensor_num 固定通道（短別名）
_NUM_PRIORITY = [
	'micPct', 'micRms',
	'alpha', 'beta', 'gamma',
	'ax', 'ay', 'az',
	'gx', 'gy', 'gz',
	'absAlpha', 'absBeta', 'absGamma',
	'compass',
	'lat', 'lon', 'gpsAcc', 'alt', 'gpsSpeed', 'gpsHeading',
	'ptrX', 'ptrY', 'ptrP',
	'temp', 'batt', 'charging', 'torch',
	'screenW', 'screenH',
	'camW', 'camH', 'camRearW', 'camRearH', 'camFrontW', 'camFrontH',
	'cameraRear', 'cameraFront',
	'liveCam', 'liveMic', 'liveMotion', 'liveGps', 'liveLink', 'liveArmed',
	'ts',
]

# 輸出自動輕濾（指數平滑）；越小越滑
FILTER_ALPHA = 0.18
_WRAP360 = frozenset(('alpha', 'compass', 'absAlpha', 'gpsHeading'))
_NO_FILTER = frozenset((
	'ts', 'raid', 'deviceId', 'label',
	'charging', 'torch', 'cameraRear', 'cameraFront',
	'screenW', 'screenH', 'camW', 'camH',
	'camRearW', 'camRearH', 'camFrontW', 'camFrontH',
	'liveCam', 'liveMic', 'liveMotion', 'liveGps', 'liveLink', 'liveArmed',
))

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
_script_path = None
_filt = {}  # (raid, key) -> smoothed float
# sensor_num 固定通道 + hold（缺值用上次，通道數永遠固定）
_num_hold = {}  # name -> last float


def _set(status=None, stage=None, error=None):
	global _status, _stage, _error
	with _lock:
		if status is not None:
			_status = status
		if stage is not None:
			_stage = stage
		if error is not None:
			_error = error


def _ensure_table(scriptOp, name):
	t = scriptOp.parent().op(name)
	if t is None:
		t = scriptOp.parent().create(tableDAT, name)
	return t


def _is_num(v):
	return isinstance(v, (int, float)) and not isinstance(v, bool)


def _filter_val(did, key, v):
	"""對連續感測值輕微平滑；角度走最短弧。"""
	if not _is_num(v):
		return v
	key = str(key)
	if key in _NO_FILTER:
		return float(v)
	v = float(v)
	fk = (str(did), key)
	prev = _filt.get(fk)
	if prev is None:
		_filt[fk] = v
		return v
	if key in _WRAP360:
		d = v - prev
		while d > 180.0:
			d -= 360.0
		while d < -180.0:
			d += 360.0
		out = prev + FILTER_ALPHA * d
		out %= 360.0
		if out < 0:
			out += 360.0
	else:
		out = prev + FILTER_ALPHA * (v - prev)
	_filt[fk] = out
	return out


def _clear_filt(did=None):
	if did is None:
		_filt.clear()
		return
	did = str(did)
	for k in list(_filt.keys()):
		if k[0] == did:
			_filt.pop(k, None)


def _reset_schema():
	"""Restart 時清空 hold。"""
	global _num_hold
	_num_hold = {}


def _flatten(obj, prefix='', out=None):
	"""葉節點攤平：a.b.c → value（bool→0/1，其餘轉字串／數）"""
	if out is None:
		out = {}
	if obj is None:
		return out
	if isinstance(obj, bool):
		out[prefix or 'value'] = 1 if obj else 0
		return out
	if _is_num(obj):
		out[prefix or 'value'] = float(obj)
		return out
	if isinstance(obj, str):
		if prefix:
			out[prefix] = obj
		return out
	if isinstance(obj, (list, tuple)):
		for i, item in enumerate(obj):
			key = '%s_%d' % (prefix, i) if prefix else str(i)
			_flatten(item, key, out)
		return out
	if isinstance(obj, dict):
		for k, v in obj.items():
			key = str(k).replace(' ', '_')
			nk = ('%s_%s' % (prefix, key)) if prefix else key
			# 跳過巨大／非感測 blob
			if key in ('ua', 'hints', 'media', 'permissions', 'gpu', 'webgpu', 'topic', 'raw'):
				if isinstance(v, (dict, list)) and key != 'topic':
					continue
			_flatten(v, nk, out)
		return out
	out[prefix or 'value'] = str(obj)
	return out


def _pick_primary(rows):
	"""選最新一包當 sensor_num 來源"""
	if not rows:
		return None, {}
	best = None
	best_ts = -1
	for did, pack in rows:
		ts = pack.get('ts') or 0
		try:
			ts = float(ts)
		except Exception:
			ts = 0
		if ts >= best_ts:
			best_ts = ts
			best = (did, pack)
	did, pack = best
	flat = _flatten(pack)
	# 便捷頂層數值覆蓋（ground 已攤平的欄優先）
	for k in _NUM_PRIORITY:
		if k in pack and pack[k] is not None:
			if isinstance(pack[k], bool):
				flat[k] = 1 if pack[k] else 0
			elif _is_num(pack[k]):
				flat[k] = float(pack[k])
	# 巢狀常見路徑別名（對齊 SensorHub slimPayload）
	aliases = {
		'alpha': ['data_orientBest_alpha', 'data_orientationUi_alpha', 'data_orientation_alpha', 'orientation_alpha'],
		'beta': ['data_orientBest_beta', 'data_orientationUi_beta', 'data_orientation_beta', 'orientation_beta'],
		'gamma': ['data_orientBest_gamma', 'data_orientationUi_gamma', 'data_orientation_gamma', 'orientation_gamma'],
		'absAlpha': [
			'data_orientationAbsolute_alpha',
			'data_absOrient_filteredAlpha',
			'data_absOrient_alpha',
		],
		'absBeta': [
			'data_orientationAbsolute_beta',
			'data_absOrient_filteredBeta',
			'data_absOrient_beta',
		],
		'absGamma': [
			'data_orientationAbsolute_gamma',
			'data_absOrient_filteredGamma',
			'data_absOrient_gamma',
		],
		'ax': ['data_motion_includingGravity_x', 'data_accel_x'],
		'ay': ['data_motion_includingGravity_y', 'data_accel_y'],
		'az': ['data_motion_includingGravity_z', 'data_accel_z'],
		'gx': ['data_motion_rotationRate_alpha', 'data_gyro_x'],
		'gy': ['data_motion_rotationRate_beta', 'data_gyro_y'],
		'gz': ['data_motion_rotationRate_gamma', 'data_gyro_z'],
		'lat': ['data_gps_latitude'],
		'lon': ['data_gps_longitude'],
		'alt': ['data_gps_altitude'],
		'gpsAcc': ['data_gps_accuracy'],
		'gpsSpeed': ['data_gps_speed'],
		'gpsHeading': ['data_gps_heading'],
		'micRms': ['data_microphone_rms'],
		'micPct': ['data_microphone_pct'],
		'ptrX': ['data_pointer_x'],
		'ptrY': ['data_pointer_y'],
		'ptrP': ['data_pointer_pressure'],
		'batt': ['data_battery_level'],
		'charging': ['data_battery_charging'],
		'temp': ['data_temperature', 'data_battery_temperature'],
		'torch': ['data_torch'],
		'compass': ['data_orientation_compassHeading', 'data_magnetometer_heading'],
		'cameraRear': ['live_cameraRear'],
		'cameraFront': ['live_cameraFront'],
		'camW': ['data_camera_width', 'data_cameras_environment_width'],
		'camH': ['data_camera_height', 'data_cameras_environment_height'],
		'camRearW': ['data_cameras_environment_width'],
		'camRearH': ['data_cameras_environment_height'],
		'camFrontW': ['data_cameras_user_width'],
		'camFrontH': ['data_cameras_user_height'],
		'screenW': ['data_screen_width', 'data_device_screen_width', 'device_screen_width'],
		'screenH': ['data_screen_height', 'data_device_screen_height', 'device_screen_height'],
		'liveCam': ['live_camera'],
		'liveMic': ['live_mic'],
		'liveMotion': ['live_motion'],
		'liveGps': ['live_gps'],
		'liveLink': ['live_link'],
		'liveArmed': ['live_armed'],
	}
	for dst, srcs in aliases.items():
		if dst in flat and flat[dst] is not None:
			continue
		for s in srcs:
			if s in flat and flat[s] is not None:
				flat[dst] = flat[s]
				break
	# 電量統一 0–100（Battery API 原始 0–1）
	bv = flat.get('batt')
	if _is_num(bv) and 0 <= float(bv) <= 1.0001:
		flat['batt'] = float(bv) * 100.0
	flat['raid'] = str(did)
	flat['deviceId'] = str(did)
	flat['label'] = str(pack.get('label') or '')
	flat['ts'] = best_ts
	return did, flat


def _flush_tables(scriptOp):
	global _dirty
	with _lock:
		if not _dirty:
			return
		rows = [(k, copy.deepcopy(v)) for k, v in _latest.items()]
		_dirty = False

	primary_id, primary_flat = _pick_primary(rows)
	smoothed = {}
	if primary_id is not None:
		for k in _NUM_PRIORITY:
			v = primary_flat.get(k)
			if isinstance(v, bool):
				smoothed[k] = 1.0 if v else 0.0
			elif _is_num(v):
				smoothed[k] = _filter_val(primary_id, k, v)
			elif k == 'ts' and v is not None and v != '':
				try:
					smoothed[k] = float(v)
				except Exception:
					pass

	try:
		scriptOp.store('latest', {k: v for k, v in rows})
		scriptOp.store('deviceIds', [k for k, _ in rows])
		scriptOp.store('primary', primary_id)
		scriptOp.store('flat', smoothed)
		with _lock:
			fp = dict(_frame_paths)
		scriptOp.store('frameRear', fp.get('rear', ''))
		scriptOp.store('frameFront', fp.get('front', ''))
	except Exception:
		pass

	# sensor_num：通道數永遠 = len(_NUM_PRIORITY)，缺值用 hold／0
	tnum = _ensure_table(scriptOp, TABLE_NUM)
	tnum.clear()
	tnum.appendRow(['name', 'value'])
	for k in _NUM_PRIORITY:
		if k in smoothed and _is_num(smoothed[k]):
			v = float(smoothed[k])
			_num_hold[k] = v
		else:
			v = _num_hold.get(k, 0.0)
		tnum.appendRow([k, v])


def _frame_dir():
	try:
		return project.folder
	except Exception:
		pass
	try:
		if _script_path:
			return os.path.dirname(str(_script_path).replace('/script', ''))
	except Exception:
		pass
	return r'd:\MyMEGA\yijiacccsss@gmail.com\#WebPage\Innerpage_SaaS\APP\WebRTC'


def _write_frame(obj):
	"""ground 轉來的 JPEG → project/sensor_rear.jpg｜sensor_front.jpg（給 Movie File In）"""
	face = str(obj.get('face') or '')
	if face not in ('rear', 'front'):
		return
	b64 = obj.get('jpeg') or obj.get('b64')
	if not b64 or not isinstance(b64, str):
		return
	try:
		raw = base64.b64decode(b64)
	except Exception:
		return
	if not raw:
		return
	folder = _frame_dir()
	try:
		os.makedirs(folder, exist_ok=True)
	except Exception:
		pass
	path = os.path.join(folder, 'sensor_%s.jpg' % face)
	tmp = path + '.tmp'
	try:
		with open(tmp, 'wb') as f:
			f.write(raw)
		try:
			os.replace(tmp, path)
		except Exception:
			if os.path.isfile(path):
				try:
					os.remove(path)
				except Exception:
					pass
			os.rename(tmp, path)
	except Exception as e:
		print('[td] frame write', face, e)
		return
	with _lock:
		_frame_paths[face] = path


_frame_paths = {}


def _ingest(obj):
	"""僅更新記憶體（可在 WS 背景執行緒呼叫）；寫表只在 onCook。"""
	global _dirty
	if not isinstance(obj, dict):
		return
	# 影像幀：寫檔即可，不進 sensor_num／設備表
	if obj.get('kind') == 'frame':
		_write_frame(obj)
		return
	did = obj.get('raid') or obj.get('deviceId')
	if not did:
		# ground 握手等無 RAID：略過表，但可記 status
		return
	did = str(did)
	obj['raid'] = did
	obj['deviceId'] = did
	with _lock:
		if obj.get('kind') in ('device-offline', 'bye') or obj.get('online') is False:
			_latest.pop(did, None)
			_clear_filt(did)
		else:
			# 合併：保留舊巢狀，新包覆蓋（避免偶發缺欄把資料洗掉）
			prev = _latest.get(did) or {}
			merged = dict(prev)
			merged.update(obj)
			if isinstance(prev.get('data'), dict) and isinstance(obj.get('data'), dict):
				d = dict(prev['data'])
				d.update(obj['data'])
				merged['data'] = d
			if isinstance(prev.get('live'), dict) and isinstance(obj.get('live'), dict):
				lv = dict(prev['live'])
				lv.update(obj['live'])
				merged['live'] = lv
			if isinstance(prev.get('device'), dict) and isinstance(obj.get('device'), dict):
				dv = dict(prev['device'])
				dv.update(obj['device'])
				merged['device'] = dv
			_latest[did] = merged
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


_ground_mtime = None
_ground_path = None


def _load_ground_html(force=False):
	"""本機 GroundHub 依 mtime 熱重載（優先 261214_GroundHub.html）。"""
	global _ground_html, _ground_mtime, _ground_path
	names = (
		'261214_GroundHub.html',
		'GroundHub.html',
		'ground.html',
	)
	cands = []
	for name in names:
		cands.extend(_local_cands(name))
	for p in cands:
		if not os.path.isfile(p):
			continue
		try:
			mt = os.path.getmtime(p)
		except Exception:
			mt = None
		if (
			not force
			and _ground_html is not None
			and _ground_path == p
			and mt is not None
			and mt == _ground_mtime
		):
			return _ground_html
		with open(p, 'rb') as f:
			_ground_html = f.read()
		_ground_path = p
		_ground_mtime = mt
		print('[td] ground from file', p, 'bytes', len(_ground_html))
		return _ground_html
	if _ground_html and not force:
		return _ground_html
	req = urllib.request.Request(
		GROUND_URL + ('?v=%d' % int(__import__('time').time())),
		headers={'User-Agent': 'TouchDesigner', 'Cache-Control': 'no-cache'}
	)
	with urllib.request.urlopen(req, timeout=12) as r:
		_ground_html = r.read()
	_ground_path = GROUND_URL
	_ground_mtime = None
	print('[td] ground fetched', GROUND_URL, 'bytes', len(_ground_html))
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


def _read_local_html(name):
	for p in _local_cands(name):
		if os.path.isfile(p):
			with open(p, 'rb') as f:
				return f.read(), p
	return None, None


def _fetch_pages_html(name):
	url = 'https://yijiamango.github.io/WebRTC/%s?v=%d' % (name, int(__import__('time').time()))
	req = urllib.request.Request(
		url,
		headers={'User-Agent': 'TouchDesigner', 'Cache-Control': 'no-cache'}
	)
	with urllib.request.urlopen(req, timeout=12) as r:
		return r.read()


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
		path = path.split('?', 1)[0].rstrip('/') or '/'
		# 別名：/rear → rear.html（TD Web Render 三路）
		aliases = {
			'/': 'ground.html',
			'/index': 'ground.html',
			'/index.html': 'ground.html',
			'/ground': 'ground.html',
			'/ground.html': 'ground.html',
			'/rear': 'rear.html',
			'/rear.html': 'rear.html',
			'/front': 'front.html',
			'/front.html': 'front.html',
			'/hub': 'ground.html',
			'/hub.html': 'ground.html',
			'/view': 'view.html',
			'/view.html': 'view.html',
		}
		if path.startswith('/mqtt') and (path.endswith('.js') or path.endswith('mqtt.min.js')):
			body = _load_mqtt_js()
			ctype = 'application/javascript; charset=utf-8'
		elif path in aliases or path.endswith('.html'):
			name = aliases.get(path) or path.rsplit('/', 1)[-1]
			if name == 'ground.html':
				body = _load_ground_html()
			else:
				body, src = _read_local_html(name)
				if body is None:
					try:
						body = _fetch_pages_html(name)
						print('[td] html fetched', name)
					except Exception as e:
						print('[td] html miss', name, e)
						body = None
				else:
					print('[td] html file', src)
			if body is None:
				msg = (
					b'missing file — repaste td_mqtt_script.py + Restart\n'
					b'front: http://127.0.0.1:8000/front.html\n'
					b'rear:  http://127.0.0.1:8000/rear.html\n'
					b'hub:   https://yijiamango.github.io/WebRTC/ground.html?auto=1\n'
				)
				hdr = (
					'HTTP/1.1 404 Not Found\r\n'
					'Content-Type: text/plain; charset=utf-8\r\n'
					'Content-Length: %d\r\n'
					'Connection: close\r\n'
					'\r\n' % len(msg)
				).encode('ascii')
				conn.sendall(hdr + msg)
				return
			ctype = 'text/html; charset=utf-8'
		else:
			msg = (
				b'use only:\n'
				b'  http://127.0.0.1:8000/front.html\n'
				b'  http://127.0.0.1:8000/rear.html\n'
				b'  https://yijiamango.github.io/WebRTC/ground.html?auto=1\n'
			)
			hdr = (
				'HTTP/1.1 404 Not Found\r\n'
				'Content-Type: text/plain; charset=utf-8\r\n'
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
	global _ground_html, _ground_mtime, _ground_path, _mqtt_js
	_stop_servers()
	_clear_filt()
	_reset_schema()
	_ground_html = None
	_ground_mtime = None
	_ground_path = None
	_mqtt_js = None
	_start_servers()
	return


def onCook(scriptOp):
	global _script_path
	_script_path = scriptOp.path
	_start_servers()
	_flush_tables(scriptOp)
	with _lock:
		st, stage, err, n, c = _status, _stage, _error, len(_latest), _clients
	scriptOp.clear()
	scriptOp.appendRow(['status', 'stage', 'clients', 'devices', 'webrender', 'tables', 'error'])
	scriptOp.appendRow([
		st,
		stage,
		c,
		n,
		'pages/ground + :%d/front|rear' % HTTP_PORT,
		TABLE_NUM,
		err
	])
	# 主執行緒自己排下一幀 cook（勿從 WS 執行緒碰 op／run → THREAD CONFLICT）
	# servers 在跑就持續 flush，表才會跟著感測跳
	if st == 'run':
		try:
			run(
				"op(%r).cook(force=True)" % scriptOp.path,
				delayFrames=1,
				fromOP=scriptOp
			)
		except Exception:
			pass
	return
