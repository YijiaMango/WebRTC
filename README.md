# YijiaMango WebRTC

## 唯一網址表

| 用途 | URL |
|------|-----|
| 手機 SensorHub | https://yijiamango.github.io/WebRTC/sensor.html?edge=512 |
| **電腦 Desk**（Webcam／螢幕分享） | https://yijiamango.github.io/WebRTC/desk.html |
| 純感測／OSC Hub | https://yijiamango.github.io/WebRTC/ground.html?auto=1 |
| 滿版前（手機） | https://yijiamango.github.io/WebRTC/front.html |
| 滿版後（手機） | https://yijiamango.github.io/WebRTC/rear.html |
| 滿版 Webcam（電腦） | https://yijiamango.github.io/WebRTC/webcam.html |
| 滿版 Screen（電腦） | https://yijiamango.github.io/WebRTC/screen.html |

## TD

1. Chrome 開 `ground.html?auto=1`（轉感測＋幀）
2. Chrome／另一台開 `desk.html` → 按 WEBCAM／SCREEN
3. `Movie File In`：
   - `sensor_front.jpg`／`sensor_rear.jpg`（手機）
   - `sensor_webcam.jpg`／`sensor_screen.jpg`（電腦）
4. 不要用多顆 Web Render 播影像

Script：`td_mqtt_script.py` → Restart  
路徑：`fetch('frameWebcam')`／`fetch('frameScreen')`
