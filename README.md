# YijiaMango WebRTC

| 用途 | URL |
|------|-----|
| 手機感測與相機 | https://yijiamango.github.io/WebRTC/sensor.html?edge=512 |
| 電腦 Webcam 與螢幕分享 | https://yijiamango.github.io/WebRTC/desk.html |
| Ground 轉發與 OSC | https://yijiamango.github.io/WebRTC/ground.html?auto=1 |
| 滿版前鏡頭 | https://yijiamango.github.io/WebRTC/front.html |
| 滿版後鏡頭 | https://yijiamango.github.io/WebRTC/rear.html |
| 滿版 Webcam | https://yijiamango.github.io/WebRTC/webcam.html |
| 滿版螢幕 | https://yijiamango.github.io/WebRTC/screen.html |

## TD

1. 開 Ground
2. 開手機 Sensor 或電腦 Desk
3. Movie File In 讀 `sensor_front.jpg`、`sensor_rear.jpg`、`sensor_webcam.jpg`、`sensor_screen.jpg`
4. Script 用 `td_mqtt_script.py`，Restart 後 `fetch('frameFront')` 等同路徑
