# YijiaMango WebRTC

## TD 唯一三個 Web Render URL

| 用途 | URL |
|------|-----|
| 純感測／OSC Hub | https://yijiamango.github.io/WebRTC/ground.html?auto=1 |
| 滿版前 | http://127.0.0.1:8000/front.html |
| 滿版後 | http://127.0.0.1:8000/rear.html |

手機：https://yijiamango.github.io/WebRTC/sensor.html?edge=512

## 本機源檔

| 源檔 | 部署 |
|------|------|
| `261214_SensorHub.html` | Pages → `sensor.html` |
| `261214_GroundHub.html` | Pages → `ground.html`（無鏡頭預覽，只轉感測） |
| `view.html` + `front.html` / `rear.html` | TD `:8000` 滿版鏡 |
| `td_mqtt_script.py` | Script DAT（`:8000` + `:9988` → `sensor_num`） |

```
SensorHub → MQTT telemetry + JPEG frame
ground.html?auto=1 → WS → TD :9988 → sensor_num
front.html / rear.html → MQTT frame 滿版
```

- 身份：`raid`
- 推 Pages：`sensor.html`／`ground.html`／`front.html`／`rear.html`／`view.html`／`td_mqtt_script.py`；勿動 `index.html`
