"""
貼進 Script DAT callbacks — 純 TD，不用 bat

自動:
- WebSocket Server  ws://127.0.0.1:9988  ← ground 轉發感測
- HTTP Server       http://127.0.0.1:8000/ground.html?auto=1  ← Web Render 開這個

輸出（同層 parent）:
- sensor_in     每設備一列，完整 JSON
- sensor_flat   每設備一列，所有葉值攤平（字串）
- sensor_num    兩列：name / value，數值通道（接 DAT to CHOP）
- storage       scriptOp.fetch('latest') / fetch('flat') / fetch('primary')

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
import copy

WS_PORT = 9988
HTTP_PORT = 8000
TABLE_IN = 'sensor_in'
TABLE_FLAT = 'sensor_flat'
TABLE_NUM = 'sensor_num'
GROUND_URL = 'https://yijiamango.github.io/WebRTC/ground.html'
MQTT_JS_URL = 'https://unpkg.com/mqtt@5.10.4/dist/mqtt.min.js'

# 優先抽出的數值欄（TD 常用）— 缺的會再補上攤平結果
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
]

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
_last_status_row = None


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


def _num_pairs(primary_flat):
	"""sensor_num 列：(name, value) 有序列表"""
	emitted = set()
	ordered = list(_NUM_PRIORITY) + [k for k in primary_flat.keys() if k not in _NUM_PRIORITY]
	pairs = []
	for k in ordered:
		if k in emitted:
			continue
		v = primary_flat.get(k)
		if v is None:
			continue
		if isinstance(v, bool):
			v = 1 if v else 0
		if _is_num(v):
			pairs.append((k, float(v)))
			emitted.add(k)
	return pairs


def _flush_tables(scriptOp):
	global _dirty
	with _lock:
		if not _dirty:
			return
		# 淺拷貝頂層即可；60Hz 下 deepcopy 整包太重
		rows = []
		for k, v in _latest.items():
			pack = dict(v)
			if isinstance(v.get('data'), dict):
				pack['data'] = dict(v['data'])
			if isinstance(v.get('live'), dict):
				pack['live'] = dict(v['live'])
			rows.append((k, pack))
		_dirty = False

	# storage：給 expression / Script CHOP 用
	try:
		scriptOp.store('latest', {k: v for k, v in rows})
		scriptOp.store('deviceIds', [k for k, _ in rows])
	except Exception:
		pass

	# 1) 完整 JSON（主設備優先；多機仍全寫）
	tin = _ensure_table(scriptOp, TABLE_IN)
	tin.clear()
	tin.appendRow(['raid', 'label', 'ts', 'json'])
	flat_rows = []
	for did, pack in rows:
		# json 欄只放精簡鍵，避免 60Hz 狂 serialize 巨型 deviceProbe
		slim = {
			'raid': did,
			'deviceId': did,
			'label': pack.get('label', ''),
			'ts': pack.get('ts', ''),
			'kind': pack.get('kind'),
			'live': pack.get('live'),
			'data': pack.get('data'),
			'alpha': pack.get('alpha'),
			'beta': pack.get('beta'),
			'gamma': pack.get('gamma'),
			'ax': pack.get('ax'),
			'ay': pack.get('ay'),
			'az': pack.get('az'),
			'gx': pack.get('gx'),
			'gy': pack.get('gy'),
			'gz': pack.get('gz'),
			'compass': pack.get('compass'),
			'lat': pack.get('lat'),
			'lon': pack.get('lon'),
			'micPct': pack.get('micPct'),
			'micRms': pack.get('micRms'),
			'ptrX': pack.get('ptrX'),
			'ptrY': pack.get('ptrY'),
			'ptrP': pack.get('ptrP'),
			'batt': pack.get('batt'),
		}
		tin.appendRow([
			did,
			pack.get('label', ''),
			str(pack.get('ts', '')),
			json.dumps(slim, ensure_ascii=False)
		])
		f = _flatten(pack)
		f['raid'] = str(did)
		f['deviceId'] = str(did)
		f['label'] = str(pack.get('label') or '')
		f['ts'] = pack.get('ts', '')
		flat_rows.append((did, f))

	# 2) 攤平寬表（每設備一列）— 只保留優先數值欄，降寬度
	keys = ['raid', 'deviceId', 'label', 'ts'] + [k for k in _NUM_PRIORITY]
	tflat = _ensure_table(scriptOp, TABLE_FLAT)
	# 結構不變就原地改 cell，避免 clear 造成 CHOP 抖
	need_rebuild = tflat.numRows != len(flat_rows) + 1 or tflat.numCols != len(keys)
	if not need_rebuild:
		for ci, k in enumerate(keys):
			if str(tflat[0, ci]) != k:
				need_rebuild = True
				break
	if need_rebuild:
		tflat.clear()
		tflat.appendRow(keys)
		for _, f in flat_rows:
			tflat.appendRow([('' if f.get(k) is None else str(f.get(k))) for k in keys])
	else:
		for ri, (_, f) in enumerate(flat_rows):
			for ci, k in enumerate(keys):
				tflat[ri + 1, ci] = '' if f.get(k) is None else str(f.get(k))

	# 3) 主設備數值 name/value → DAT to CHOP（Channel per Row）
	primary_id, primary_flat = _pick_primary(rows)
	try:
		scriptOp.store('primary', primary_id)
		scriptOp.store('flat', primary_flat)
	except Exception:
		pass
	pairs = _num_pairs(primary_flat)
	tnum = _ensure_table(scriptOp, TABLE_NUM)
	need_rebuild = tnum.numRows != len(pairs) + 1 or tnum.numCols < 2
	if not need_rebuild:
		if str(tnum[0, 0]) != 'name' or str(tnum[0, 1]) != 'value':
			need_rebuild = True
		else:
			for i, (k, _) in enumerate(pairs):
				if str(tnum[i + 1, 0]) != k:
					need_rebuild = True
					break
	if need_rebuild:
		tnum.clear()
		tnum.appendRow(['name', 'value'])
		for k, v in pairs:
			tnum.appendRow([k, v])
	else:
		for i, (k, v) in enumerate(pairs):
			tnum[i + 1, 1] = v


def _ingest(obj):
	"""僅更新記憶體（可在 WS 背景執行緒呼叫）；寫表只在 onCook。"""
	global _dirty
	if not isinstance(obj, dict):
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
	_stop_servers()
	_start_servers()
	return


def onCook(scriptOp):
	global _script_path, _last_status_row
	_script_path = scriptOp.path
	_start_servers()
	_flush_tables(scriptOp)  # 無新包則立刻 return，不重寫大表
	with _lock:
		st, stage, err, n, c = _status, _stage, _error, len(_latest), _clients
	row = (
		st,
		stage,
		c,
		n,
		'http://127.0.0.1:%d/ground.html?auto=1' % HTTP_PORT,
		'%s + %s + %s' % (TABLE_IN, TABLE_FLAT, TABLE_NUM),
		err
	)
	# 狀態列有變才重寫，避免每幀 clear DAT
	if row != _last_status_row:
		_last_status_row = row
		scriptOp.clear()
		scriptOp.appendRow(['status', 'stage', 'clients', 'devices', 'webrender', 'tables', 'error'])
		scriptOp.appendRow(list(row))
	# 有 client：每幀 cook（對齊 60FPS）；無資料時原地 skip flush，不重寫大表
	# 閒置放慢，避免空轉吃 FPS
	if st == 'run':
		delay = 1 if c > 0 else 20
		try:
			run(
				"op(%r).cook(force=True)" % scriptOp.path,
				delayFrames=delay,
				fromOP=scriptOp
			)
		except Exception:
			pass
	return
