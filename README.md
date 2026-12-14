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

**感測 → TD**

```
sensor.html → MQTT wss://broker.emqx.io:8084/mqtt
td-bridge.mjs（本機 Server :9988）← 訂閱同一 MQTT
TD WebSocket DAT（Client）→ ws://127.0.0.1:9988
Web Render → ground.html?auto=1（只看設備，可選）
```

- TD WebSocket DAT 是 **Client**，不會聽 port；必須先跑 `啟動TD橋接.bat`
- HTTPS 的 ground 頁無法當 Server，也不能穩定連本機 `ws://`；訊號走 bridge
- 身份：`deviceId`（localStorage）
- 推 Pages：只覆寫 `sensor.html`／`ground.html`／bridge 相關，勿動 `index.html`
