# YijiaMango WebRTC

## 網址

| 項目 | 連結 |
|------|------|
| 影音入口 | https://yijiamango.github.io/WebRTC/ |
| 影音頻道 | https://yijiamango.github.io/WebRTC/321 |
| SensorHub | https://yijiamango.github.io/WebRTC/sensor.html |
| Ground Hub | https://yijiamango.github.io/WebRTC/ground.html |

頻道範圍：`321`–`370`

## 本機檔

| 項目 | 路徑 |
|------|------|
| 影音 hub | `APP/WebRTC/index.html` |
| SensorHub | `APP/WebRTC/261214_WebRTC.html` |
| Ground Hub | `APP/WebRTC/ground.html` |
| 遠端 repo | https://github.com/YijiaMango/WebRTC |

## 架構

**影音頻道**

- 畫面：WebRTC
- 信令：WebSocket → Zrok `yijiamango{port}.share.zrok.io`

**感測上報**

```
sensor.html → MQTT wss://broker.emqx.io:8084/mqtt
  yijia/sensorhub/dev/{deviceId}
  yijia/sensorhub/presence/{deviceId}
→ ground.html → ws://127.0.0.1:9988
```

- 身份：`deviceId`（localStorage）
- 推 Pages：只覆寫 `sensor.html`／`ground.html`，勿動 `index.html`
