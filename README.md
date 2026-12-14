## 最短網址

- 入口（影音頻道 hub，別亂改）：[https://yijiamango.github.io/WebRTC/](https://yijiamango.github.io/WebRTC/)
- 頻道：[https://yijiamango.github.io/WebRTC/321](https://yijiamango.github.io/WebRTC/321)
- SensorHub（手機硬體，來源 `APP/WebRTC/261214_WebRTC.html`）：[https://yijiamango.github.io/WebRTC/sensor.html](https://yijiamango.github.io/WebRTC/sensor.html)
- Ground Hub（地端／TD）：[https://yijiamango.github.io/WebRTC/ground.html](https://yijiamango.github.io/WebRTC/ground.html)

影音 Hub `5×10`（321–370）與 SensorHub 分開；測硬體用 `sensor.html`。

---

## Sensor → Ground → TD（用設備 IID，無房間碼）

| 角色 | 頁面 | 做什麼 |
|------|------|--------|
| 手機 | `sensor.html` | 每台 `localStorage` 固定 IID，啟動後上報 |
| 地端 | `ground.html` | 訂閱全部設備、依 IID 列表、轉 `ws://127.0.0.1:9988` |
| TD | WebSocket DAT | Server 模式收一行 JSON |

### 主題

- Broker：`wss://broker.emqx.io:8084/mqtt`
- 設備：`yijia/sensorhub/dev/{deviceId}`
- 在線：`yijia/sensorhub/presence/{deviceId}`（retain）

### 流程

1. TD：WebSocket DAT → Active On、Server、Port `9988`
2. 本機：`ground.html?auto=1`
3. 手機：`sensor.html` → 啟動（自動上報，IID 在 LINK 面板）
