# YijiaMango WebRTC

## 網址

| 項目 | 連結 |
|------|------|
| 影音入口 | https://yijiamango.github.io/WebRTC/ |
| 影音頻道 | https://yijiamango.github.io/WebRTC/321 |
| SensorHub | https://yijiamango.github.io/WebRTC/sensor.html?edge=512 |
| Ground Hub | https://yijiamango.github.io/WebRTC/ground.html?auto=1 |

頻道範圍：`321`–`370`

## 本機檔

| 項目 | 路徑 |
|------|------|
| 影音 hub | `APP/WebRTC/index.html` |
| SensorHub | `APP/WebRTC/261214_WebRTC.html` |
| Ground Hub | `APP/WebRTC/ground.html` |
| TD Script | `APP/WebRTC/td_mqtt_script.py` |
| 遠端 repo | https://github.com/YijiaMango/WebRTC |

## 架構

**影音頻道**

- 畫面：WebRTC
- 信令：WebSocket → Zrok `yijiamango{port}.share.zrok.io`

**感測 → TD（純 TD，不用 bat）**

```
sensor.html → MQTT (emqx)
TD Script DAT = td_mqtt_script.py
  ├─ WS :9988  ← ground 轉發
  ├─ HTTP :8000/ground.html?auto=1
  └─ Table DAT sensor_in
Web Render URL = http://127.0.0.1:8000/ground.html?auto=1
```

1. Script DAT callbacks 貼 `td_mqtt_script.py`
2. 狀態列出現 `run` / `ws:9988 http:8000`
3. Web Render 開上面 URL → `clients` ≥ 1
4. 手機開 SensorHub 上報 → `sensor_in` 有列

- 身份：`deviceId`（localStorage）
- 推 Pages：只覆寫 `sensor.html`／`ground.html`，勿動 `index.html`
