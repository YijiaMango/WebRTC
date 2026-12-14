# YijiaMango WebRTC

## 唯一網址表

| 用途 | URL |
|------|-----|
| 手機 SensorHub | https://yijiamango.github.io/WebRTC/sensor.html?edge=512 |
| 純感測／OSC Hub | https://yijiamango.github.io/WebRTC/ground.html?auto=1 |
| 滿版前（預覽用） | https://yijiamango.github.io/WebRTC/front.html |
| 滿版後（預覽用） | https://yijiamango.github.io/WebRTC/rear.html |

## TD 效能（不要用 3 顆 Web Render）

三顆 CEF Web Render 會把專案拖到 ~25fps。正確吃法：

1. **Hub**：系統 **Chrome** 開 `ground.html?auto=1`（不要 Web Render）
2. **前／後影像**：`Movie File In` TOP  
   - `project 資料夾/sensor_front.jpg`  
   - `project 資料夾/sensor_rear.jpg`  
   - Play Mode：連續／Reload 每幀或 Sequential  
3. Script DAT 貼 `td_mqtt_script.py` → 自動把幀寫進上述 jpg  
4. **刪掉／關掉** 用來播前後鏡的 Web Render

路徑也可：`op('script1').fetch('frameFront')`／`fetch('frameRear')`

## 管線

```
SensorHub → MQTT (telemetry + JPEG frame)
Chrome ground.html → WS :9988 → sensor_num + sensor_*.jpg
Movie File In ← sensor_front.jpg / sensor_rear.jpg
```
