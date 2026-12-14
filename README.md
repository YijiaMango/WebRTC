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
  ├─ WS :9988  ← ground 轉發（完整 telemetry + 扁平數值）
  ├─ HTTP :8000/ground.html?auto=1
  ├─ Table DAT sensor_in    ← 完整 JSON
  ├─ Table DAT sensor_flat  ← 每設備一列攤平
  └─ Table DAT sensor_num   ← name/value 數值（DAT to CHOP）
Web Render URL = http://127.0.0.1:8000/ground.html?auto=1
```

1. Script DAT callbacks **整份重貼** `td_mqtt_script.py` → Pulse `Restart Servers`
2. 狀態列出現 `run` / `ws:9988 http:8000`
3. Web Render 開上面 URL → `clients` ≥ 1
4. 手機開 SensorHub（點任意處啟動）→ 三張表有資料

**TD 取數**

| 要什麼 | 怎麼取 |
|--------|--------|
| 完整包 | `op('sensor_in')[1,'json']` 或 `op('script1').fetch('latest')` |
| 多機攤平 | `op('sensor_flat')` |
| CHOP 通道 | `sensor_num` → DAT to CHOP（Channel per Row，First Column = names）→ `alpha`/`ax`/`lat`/`ptrX`… |
| 主設備 flat dict | `op('script1').fetch('flat')['alpha']` |

常用通道（對齊訊號欄順序）：`micPct micRms` → `alpha beta gamma ax ay az gx gy gz` → `absAlpha absBeta absGamma compass` → `lat lon gpsAcc alt gpsSpeed gpsHeading` → `ptrX ptrY ptrP` → `temp batt charging torch` → `camRearW camFrontW`…

- 身份：`raid`（localStorage；舊欄位 `deviceId` 相容）
- 推 Pages：只覆寫 `sensor.html`／`ground.html`／`td_mqtt_script.py`，勿動 `index.html`
