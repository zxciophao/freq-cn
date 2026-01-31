# 本地启动（含 Telegram + WebUI）

本文档用于在本仓库内本地启动 freqtrade，并同时启用 Telegram 与 WebUI（FreqUI）。

## 1. 安装与环境准备

在仓库根目录执行：

```bash
./setup.sh -i
source .venv/bin/activate
```

如果提示 `freqtrade: command not found`，请确认已激活虚拟环境。

## 2. 配置文件

当前配置文件：`user_data/config.json`

请确保配置中至少包含：

```json
"telegram": {
  "enabled": true,
  "token": "YOUR_TELEGRAM_BOT_TOKEN",
  "chat_id": "YOUR_CHAT_ID"
},
"api_server": {
  "enabled": true,
  "listen_ip_address": "127.0.0.1",
  "listen_port": 8080,
  "username": "Freqtrader",
  "password": "SuperSecret1!",
  "jwt_secret_key": "somethingrandom",
  "ws_token": "secret_Ws_t0ken",
  "CORS_origins": []
}
```

> 建议不要将真实 Token/密码提交到代码仓库，可用私有配置文件或环境变量覆盖。

## 3. 安装/更新 FreqUI

如果尚未安装 UI：

```bash
freqtrade install-ui
```

## 4. 启动（同时启用 Telegram + WebUI）

```bash
freqtrade trade --config user_data/config.json --strategy SampleStrategy
```

启动后：

- WebUI 地址：`http://127.0.0.1:8080`
- Telegram 将自动接收 bot 消息

## 5. Webserver 模式（可选）

如果需要通过 UI 使用数据下载/回测等功能：

```bash
freqtrade webserver --config user_data/config.json
```

## 6. 常见检查

- API 健康检查：`http://127.0.0.1:8080/api/v1/ping` 应返回 `{"status":"pong"}`
- 确保 `api_server.enabled = true`
- 确保 Telegram `enabled = true` 且 token/chat_id 正确
