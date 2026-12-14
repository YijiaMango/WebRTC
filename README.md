# YijiaMango WebRTC

## 網址

| 項目 | 連結 |
|------|------|
| 影音入口 | https://yijiamango.github.io/WebRTC/ |
| 影音頻道 | https://yijiamango.github.io/WebRTC/321 |
| SensorHub | https://yijiamango.github.io/WebRTC/sensor.html |
| Ground Hub | https://yijiamango.github.io/WebRTC/ground.html?auto=1 |

頻道範圍：`321`–`370`

## 本機檔

| 項目 | 路徑 |
|------|------|
| 影音 hub | `APP/WebRTC/index.html` |
| SensorHub | `APP/WebRTC/261214_WebRTC.html` |
| Ground Hub | `APP/WebRTC/ground.html` |
| TD 橋接 | `APP/WebRTC/td-bridge.mjs` + `啟動TD橋接.bat` |
| 遠端 repo | https://github.com/YijiaMango/WebRTC |

## 架構

**影音頻道**

- 畫面：WebRTC
- 信令：WebSocket → Zrok `yijiamango{port}.share.zrok.io`

**感測 → TD（建議：全在 TD 內）**

```
sensor.html → MQTT
TD Text DAT 跑 td_mqtt_script.py → Table DAT「sensor_in」
Web Render → ground.html?auto=1（可選看板）
```

1. TD：Textport → `pip install paho-mqtt`
2. 新建 Text DAT，貼上 `td_mqtt_script.py` 全文
3. 看 Table DAT `sensor_in`

備援（外面 bat）：`啟動TD橋接.bat` + WebSocket DAT Client `127.0.0.1:9988`

- 身份：`deviceId`（localStorage）
- 推 Pages：只覆寫 `sensor.html`／`ground.html`，勿動 `index.html`
