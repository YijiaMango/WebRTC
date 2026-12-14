# YijiaMango WebRTC

## 唯一網址表（全部 Pages，同一網域）

| 用途 | URL |
|------|-----|
| 手機 SensorHub | https://yijiamango.github.io/WebRTC/sensor.html?edge=512 |
| 純感測／OSC Hub | https://yijiamango.github.io/WebRTC/ground.html?auto=1 |
| 滿版前 | https://yijiamango.github.io/WebRTC/front.html |
| 滿版後 | https://yijiamango.github.io/WebRTC/rear.html |

TD Web Render 直接貼上面三個（Hub／前／後）；本機只需跑 `td_mqtt_script.py`（WS `:9988` 收感測）。`:8000` 可當備援，非正式網址。

## 本機源檔

| 源檔 | 部署 |
|------|------|
| `261214_SensorHub.html` | → `sensor.html` |
| `261214_GroundHub.html` | → `ground.html` |
| `front.html`／`rear.html`／`view.html` | → 同名 Pages |
| `td_mqtt_script.py` | Script DAT |

```
SensorHub → MQTT telemetry + JPEG frame
ground.html?auto=1 → WS → TD :9988 → sensor_num
front.html / rear.html → MQTT frame 滿版
```
