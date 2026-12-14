# NekoDrop Multi-Platform Chat & Notification Push (`io.github.zheznanohana.push`)

> **Requirement / 版本要求**: Requires **NekoDrop 3.2.0 or later** (`minNekodrop: "3.2.0"`), using the `ui-bar` and `ui-menu` frontend extension APIs. / 需要 **NekoDrop 3.2.0 及以上版本**（使用 `ui-bar` 与 `ui-menu` 前端交互条及菜单接口）。

A native Windows (`api: 3`) NekoDrop integration plugin for pushing URLs and files to chat and notification services over outbound HTTPS inside NekoDrop's AppContainer sandbox.

## Supported Targets

| Target | URLs (`send_urls`) | Text Files (`<= 4 KB`) | Binary Files |
|---|---|---|---|
| **Telegram** | Yes (`nikoksr/notify/service/telegram` + `@channel` Bot API) | Yes | Yes (`sendDocument`, up to 50 MB) |
| **Bark** | Yes (`url` + `copy` JSON payload) | Yes (`nikoksr/notify/service/bark`) | No (explicit error) |
| **ntfy** | Yes (`PUT`/`POST` with `Title`, `Click`, Bearer auth) | Yes | Yes (streaming `PUT` with `Filename`) |
| **Feishu / Lark** | Yes (`nikoksr/notify/service/lark` & HMAC-SHA256 `WithSign`) | Yes | No (explicit error) |
| **Discord** | Yes (`nikoksr/notify/service/http` JSON) | Yes | Yes (`multipart/form-data` up to 25 MB) |
| **Slack** | Yes (`nikoksr/notify/service/http` JSON) | Yes | No (explicit error) |
| **DingTalk** | Yes (`nikoksr/notify/service/dingding` / HTTP webhook) | Yes | No (explicit error) |
| **Custom Webhook** | Yes (`nikoksr/notify/service/http` JSON) | Yes | No (explicit error) |

When 2 or more targets are active, an **All Push Targets** (`all`) virtual peer is exposed to broadcast concurrently. When 0 targets are configured, a **Push Setup…** (`setup`) peer opens a setup guidance dialog.

## Build & Test

```powershell
go test -v ./...
$env:GOOS = "windows"; $env:GOARCH = "amd64"; $env:CGO_ENABLED = "0"
go build -trimpath -ldflags "-s -w" -o nekodrop-push.exe ./cmd/nekodrop-push
```
