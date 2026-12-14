# YijiaMango WebRTC

## 網址

| 項目 | 連結 |
|------|------|
| 影音入口 | https://yijiamango.github.io/WebRTC/ |
| SensorHub（手機） | https://yijiamango.github.io/WebRTC/sensor.html?edge=512 |
| GroundHub（地端） | https://yijiamango.github.io/WebRTC/ground.html?auto=1 |
| TD 滿版後 | http://127.0.0.1:8000/rear.html （Pages: …/rear.html） |
| TD 滿版前 | http://127.0.0.1:8000/front.html |
| TD 純 OSC Hub | http://127.0.0.1:8000/hub.html |

**TD 三路 Web Render**

| Web Render | URL |
|------------|-----|
| 滿版後 | `http://127.0.0.1:8000/rear.html` |
| 滿版前 | `http://127.0.0.1:8000/front.html` |
| 純 OSC Hub | `http://127.0.0.1:8000/hub.html` |

## 本機檔（主程式）

| 角色 | 本機源檔 | Pages／TD 部署名 |
|------|----------|------------------|
| 手機感測＋RTC 發送 | `APP/WebRTC/261214_SensorHub.html` | `sensor.html` |
| 地端畫面＋信令應答＋轉 TD | `APP/WebRTC/261214_GroundHub.html` | `ground.html` |
| TD 本機伺服（WS/HTTP） | `APP/WebRTC/td_mqtt_script.py` | 同名貼 Script DAT |
| 舊影音 hub（忽略） | `index.html` | 勿混用 |

遠端 repo：https://github.com/YijiaMango/WebRTC

命名：`YYMMDD_SensorHub`／`YYMMDD_GroundHub`（版本前綴）。不要用「信令／伺服」當檔名——兩邊都做 MQTT 信令；真正本機伺服是 `td_mqtt_script.py`。

## 架構

```
261214_SensorHub.html → Pages sensor.html
  ├─ telemetry  yijia/sensorhub/dev/{raid}
  └─ WebRTC 信令 yijia/sensorhub/rtc/{raid}  → 雙鏡影像
261214_GroundHub.html → TD :8000/ground.html?auto=1 或 Pages
  ├─ 顯示前後鏡頭 <video>
  └─ WS → TD :9988 感測
td_mqtt_script.py → sensor_num（DAT to CHOP）
```

1. Script DAT 貼 `td_mqtt_script.py` → Restart（本機優先 `261214_GroundHub.html`）
2. Web Render／Chrome：`http://127.0.0.1:8000/ground.html?auto=1`
3. 手機 HTTPS SensorHub 點任意處啟動
4. Ground 卡 `RTC CONNECTED`＝影像通

**TD 取數**

| 要什麼 | 怎麼取 |
|--------|--------|
| CHOP 通道 | `sensor_num` → DAT to CHOP（Channel per Row） |
| 完整包 | `op('script1').fetch('latest')` / `fetch('flat')` |
| 影像 | GroundHub `<video>` |

- 身份：`raid`
- 推 Pages：`sensor.html`←SensorHub、`ground.html`←GroundHub、`td_mqtt_script.py`；勿動 `index.html`
