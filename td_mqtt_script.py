"""
Script DAT Callbacks — 整份貼進「script1_callbacks」（連在 Script DAT 下面那個）
不要貼進上面空的 script1。

第一次（只需一次）Textport：
  pip install paho-mqtt

手機 sensor.html 按啟動後，同層會出現／更新 Table DAT：sensor_in
"""

import json
import threading

TOPIC = 'yijia/sensorhub/#'
TABLE_NAME = 'sensor_in'
HOST = 'broker.emqx.io'
PORT = 8084

_client = None
_thread = None
_lock = threading.Lock()
_latest = {}
_error = ''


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


def _on_message(scriptOp_ref):
	def handler(_c, _u, msg):
		nonlocal scriptOp_ref
		try:
			data = json.loads(msg.payload.decode('utf-8'))
		except Exception:
			return
		if not isinstance(data, dict) or not data.get('deviceId'):
			return
		did = str(data['deviceId'])
		topic = str(msg.topic)
		with _lock:
			if data.get('kind') == 'bye' or data.get('online') is False:
				_latest.pop(did, None)
			elif '/presence/' in topic and data.get('kind') != 'telemetry':
				prev = _latest.get(did) or {'deviceId': did}
				prev['label'] = data.get('label') or prev.get('label', '')
				_latest[did] = prev
			else:
				_latest[did] = data
		try:
			_write_table(scriptOp_ref)
		except Exception:
			pass
	return handler


def _run(scriptOp):
	global _client, _error
	try:
		import paho.mqtt.client as mqtt
	except Exception as e:
		_error = 'pip install paho-mqtt'
		print('[sensor]', _error, e)
		return
	try:
		try:
			c = mqtt.Client(
				mqtt.CallbackAPIVersion.VERSION1,
				client_id='td_' + str(abs(hash(id(scriptOp))))[:8],
				transport='websockets'
			)
		except Exception:
			c = mqtt.Client(
				client_id='td_' + str(abs(hash(id(scriptOp))))[:8],
				transport='websockets'
			)
		c.tls_set()
		c.on_message = _on_message(scriptOp)

		def on_connect(client, _u, _f, rc, *a):
			if rc == 0 or str(rc) in ('0', 'Success'):
				client.subscribe(TOPIC, qos=0)
				print('[sensor] MQTT OK', TOPIC)
			else:
				print('[sensor] MQTT fail', rc)

		c.on_connect = on_connect
		c.connect(HOST, PORT, keepalive=30)
		_client = c
		c.loop_forever()
	except Exception as e:
		_error = str(e)
		print('[sensor] error', e)


def _ensure_thread(scriptOp):
	global _thread
	if _thread and _thread.is_alive():
		return
	_thread = threading.Thread(target=_run, args=(scriptOp,), daemon=True)
	_thread.start()
	print('[sensor] started → table', TABLE_NAME)


def onSetupParameters(scriptOp):
	page = scriptOp.appendCustomPage('Sensor')
	p = page.appendPulse('Restart')
	p[0].label = 'Restart MQTT'
	return


def onPulse(par):
	global _client, _thread
	if par.name != 'Restart':
		return
	try:
		if _client:
			_client.loop_stop()
			_client.disconnect()
	except Exception:
		pass
	_client = None
	_thread = None
	_ensure_thread(par.owner)
	return


def onCook(scriptOp):
	_ensure_thread(scriptOp)
	# Script DAT 本身顯示狀態列
	n = 0
	with _lock:
		n = len(_latest)
	scriptOp.clear()
	scriptOp.appendRow(['status', 'devices', 'error'])
	alive = 1 if (_thread and _thread.is_alive()) else 0
	scriptOp.appendRow(['run' if alive else 'stop', n, _error])
	return
