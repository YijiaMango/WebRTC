## 最短網址

- 入口：[https://yijiamango.github.io/WebRTC/](https://yijiamango.github.io/WebRTC/)
- 頻道：[https://yijiamango.github.io/WebRTC/321](https://yijiamango.github.io/WebRTC/321)
- SensorHub（手機）：[https://yijiamango.github.io/WebRTC/sensor.html](https://yijiamango.github.io/WebRTC/sensor.html)
- Ground Hub（地端／TD）：[https://yijiamango.github.io/WebRTC/ground.html](https://yijiamango.github.io/WebRTC/ground.html)

Hub `5×10`（321–370），不通顯示ｘ；開著的格自動更新畫面。

---

## Sensor → Ground → TD 握手

GitHub Pages 是靜態站，多機轉發走公共 MQTT（WSS），地端頁再轉本機 TD WebSocket。

| 角色 | 頁面 | 做什麼 |
|------|------|--------|
| 手機 | `sensor.html` | 每台固定 `deviceId`（localStorage），同一 `room` 上報感測 JSON |
| 地端 | `ground.html` | 訂閱房間、列出在線設備、轉發到 `ws://127.0.0.1:9988` |
| TD | WebSocket DAT | Server 模式收一行一行 JSON |

### 主題

- Broker：`wss://broker.emqx.io:8084/mqtt`
- 前綴：`yijia/sensorhub/{room}/`
- 設備資料：`…/dev/{deviceId}`
- 在線狀態：`…/presence/{deviceId}`（retain）

### 手機

1. 開 `sensor.html?room=321`（或頁面裡改房間）
2. 按「啟動」→ 感測 + 自動 MQTT 上報  
3. 設備碼在 LINK 面板，可複製；「停止」會斷線並送 `bye`

### 地端 + TD

1. TD：WebSocket DAT → **Active On**、**Server**、Port **9988**
2. 本機開 `ground.html?room=321&auto=1`（可加 `&td=ws://127.0.0.1:9988`）
3. 按「開始接收」（`auto=1` 會自動）
4. TD 每幀文字＝一個 JSON；也可在瀏覽器讀 `window.YijiaGroundHub.devices`

### 封包形狀（精簡）

```json
{
  "v": 1,
  "kind": "telemetry",
  "room": "321",
  "deviceId": "a1b2c3d4",
  "label": "Pixel 8",
  "ts": 0,
  "live": { "camera": true, "mic": true, "motion": true, "gps": false },
  "data": { "orientation": {}, "motion": {}, "gyro": {}, "gps": null, "pointer": {}, "battery": {} }
}
```

地端轉給 TD 時再包一層：`{ kind: "device", deviceId, data, live, … }`。
