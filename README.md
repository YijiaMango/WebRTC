# YijiaMango WebRTC

| 用途 | URL |
|------|-----|
| 感測與相機 | https://yijiamango.github.io/WebRTC/sensor.html?edge=512 |
| Ground 轉發與 OSC | https://yijiamango.github.io/WebRTC/ground.html?auto=1 |
| 滿版前鏡頭 | https://yijiamango.github.io/WebRTC/front.html |
| 滿版後鏡頭 | https://yijiamango.github.io/WebRTC/rear.html |
| 滿版螢幕 | https://yijiamango.github.io/WebRTC/screen.html |

## 影像低延遲（LAN）

同網段把 TD 的 IP 帶進網址，影像直送 `:9988`，不經公網 MQTT：

`https://yijiamango.github.io/WebRTC/sensor.html?edge=512&td=ws://192.168.1.20:9988`

本機電腦可用：`&td=ws://127.0.0.1:9988` 或 `&pipe=lan`

感測資料仍走 MQTT → Ground；只有 JPEG 幀改 LAN。
