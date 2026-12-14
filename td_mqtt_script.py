# 用法（全在 TD 裡，不用 bat、不用 WebSocket DAT）:
# 1. Textport → Open Command Prompt → 執行:  pip install paho-mqtt
# 2. 新建 Text DAT，把本檔全部貼上，Language = Python
# 3. 旁邊會出現／更新 Table DAT「sensor_in」= 各手機最新 JSON
# 4. Web Render 可開 https://yijiamango.github.io/WebRTC/ground.html?auto=1 只當看板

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
_started = False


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
            pack.get('ts', ''),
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


def _on_connect(client, _u, _f, rc, *_a):
    # rc / reason_code 相容新舊 paho
    ok = rc == 0 or str(rc) in ('0', 'Success')
    if ok:
        client.subscribe(TOPIC, qos=0)
        print('[sensor] MQTT connected, sub', TOPIC)
    else:
        print('[sensor] MQTT connect failed', rc)


def _run():
    global _client
    import paho.mqtt.client as mqtt
    try:
        c = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION1,
            client_id='td_' + str(abs(hash(id(me))))[:8],
            transport='websockets'
        )
    except Exception:
        c = mqtt.Client(client_id='td_' + str(abs(hash(id(me))))[:8], transport='websockets')
    c.tls_set()
    c.on_connect = _on_connect
    c.on_message = _on_message
    c.connect(HOST, PORT, keepalive=30)
    _client = c
    c.loop_forever()


def start():
    global _thread, _started
    if _thread and _thread.is_alive():
        return
    _started = True
    _thread = threading.Thread(target=_run, daemon=True)
    _thread.start()
    print('[sensor] thread start — table:', TABLE_NAME)


def stop():
    global _client
    try:
        if _client:
            _client.loop_stop()
            _client.disconnect()
    except Exception:
        pass
    _client = None


# Text DAT 勾 Run → 每次 cook 只確保 thread 活著
def onFrameStart(frame):
    if not _started:
        try:
            start()
        except Exception as e:
            print('[sensor]', e)
            print('請先: pip install paho-mqtt')
    return

start()
