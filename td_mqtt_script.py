# ============================================================
# 不要貼在 Text DAT！Text DAT 不會執行程式。
#
# 正確步驟：
# 1. Textport 視窗輸入:  pip install paho-mqtt
# 2. 按 Tab 開 OP 選單 → 選 DAT → Script（不是 Text）
# 3. 把「下面從 import 開始到檔尾」全部貼進 Script DAT
# 4. 打開 Textport 看有沒有 [sensor] MQTT connected
# 5. 同層會出現 Table DAT「sensor_in」
# ============================================================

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


def _table():
	t = op(TABLE_NAME)
	if t is None:
		t = parent().create(tableDAT, TABLE_NAME)
	return t


def _write_table():
	t = _table()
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


def _on_message(_c, _u, msg):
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
	_write_table()


def _on_connect(client, _u, _f, rc, *args):
	ok = (rc == 0) or (str(rc) in ('0', 'Success'))
	if ok:
		client.subscribe(TOPIC, qos=0)
		print('[sensor] MQTT connected →', TOPIC)
	else:
		print('[sensor] MQTT connect failed:', rc)


def _run():
	global _client
	try:
		import paho.mqtt.client as mqtt
	except Exception as e:
		print('[sensor] 缺少 paho-mqtt。Textport 執行: pip install paho-mqtt')
		print(e)
		return
	try:
		c = mqtt.Client(
			mqtt.CallbackAPIVersion.VERSION1,
			client_id='td_' + str(abs(hash(id(me))))[:8],
			transport='websockets'
		)
	except Exception:
		c = mqtt.Client(
			client_id='td_' + str(abs(hash(id(me))))[:8],
			transport='websockets'
		)
	try:
		c.tls_set()
	except Exception as e:
		print('[sensor] tls_set error', e)
	c.on_connect = _on_connect
	c.on_message = _on_message
	try:
		c.connect(HOST, PORT, keepalive=30)
		_client = c
		print('[sensor] connecting', HOST, PORT)
		c.loop_forever()
	except Exception as e:
		print('[sensor] connect/loop error', e)


def start():
	global _thread
	if _thread and _thread.is_alive():
		print('[sensor] already running')
		return
	_thread = threading.Thread(target=_run, name='sensor_mqtt', daemon=True)
	_thread.start()
	print('[sensor] thread started, table=', TABLE_NAME)


def onCook(dat):
	# Script DAT 每次 cook 確保 thread 活著
	if not _thread or not _thread.is_alive():
		start()
	return


# Script DAT 載入立刻啟動一次
start()
