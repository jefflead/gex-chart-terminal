# GEX Chart Terminal

一个独立的小项目：用 TqSdk 拉取中国期货 K 线，用 `osc_extreme_30m_app` 的 `lightweight-charts` 风格展示主图 K 线 + VWAP AA，副图接入 CVD Oscillator（TradingView 公式版本）。

这版已经引入：

- `AUTO` 自动匹配交易所
- `主力 / 精确合约` 两种解析模式
- 已将 `GEX 墙` 计算核心并入当前项目，并叠加到主图上显示

## TQ_USER / TQ_PASS 在哪里设置

当前项目会优先读取环境变量，也会自动读取当前目录下的 `.env` 文件。

推荐方式：

1. 复制 `.env.example` 为 `.env`
2. 填入你的快期账号密码

也可以直接在 PowerShell 里临时设置：

```powershell
$env:TQ_USER="你的快期账号"
$env:TQ_PASS="你的快期密码"
```

注意：

- 本项目代码读取的是 `os.environ`，不是自动读取系统任意 `.env`
- 现在已经加了 `gex-chart-terminal/.env` 自动加载，所以放在这个项目目录最方便
- `gex-dashboard` 目录里原来有启动说明文件也写过这两个变量，但不建议把真实账号密码长期写死在说明文件里

## 天勤代理

如果部署服务器直连不到天勤，可以给 TqSdk 配置出站代理。

优先方式：

```env
TQ_PROXY_URL=http://username:password@host:port
```

也支持拆分配置：

```env
TQ_PROXY_SCHEME=http
TQ_PROXY_HOST=127.0.0.1
TQ_PROXY_PORT=54324
TQ_PROXY_USERNAME=your_proxy_user
TQ_PROXY_PASSWORD=your_proxy_password
```

说明：

- 程序启动后会自动把该代理同步到 `HTTP_PROXY`、`HTTPS_PROXY`、`ALL_PROXY`、`WS_PROXY`、`WSS_PROXY`
- 这样 `requests`、`websockets` 和 TqSdk 内部 `aiohttp` 请求都会统一走代理
- 如果只配置了用户名或密码其中一个，程序会直接报错，避免半配置状态排查困难

## 启动

```powershell
cd c:\code\yacaoCOde\gex-chart-terminal
pip install -r requirements.txt
python main.py
```

浏览器打开：

- http://localhost:8012/

## 登录保护

设置环境变量 `APP_PASSWORD` 即启用登录保护：

- 本地开发：写到 `gex-chart-terminal/.env` 里
- Docker 部署：写到服务器的 compose `.env` 里

启用后访问首页会跳转到 `/login`。登录状态有效期为 24 小时，过期后需要重新输入密码。
如果希望部分来源 IP 免密直进，可额外设置 `APP_TRUSTED_IPS`，支持逗号分隔，例如 `83.229.127.69,140.245.66.98,158.180.89.179`。

## Docker 部署

见：[DEPLOY_DOCKER.md](file:///c:/code/yacaoCOde/gex-chart-terminal/DEPLOY_DOCKER.md)

## 页面输入说明

- 输入 `au`：如果选择 `主力`，会自动解析成当前主力合约
- 输入 `au2608`：如果选择 `精确合约`，会自动匹配交易所并解析成完整代码
- 输入 `SHFE.au2608`：会直接按完整代码查询

## API

- `GET /api/series?symbol=au&exchange=AUTO&contract_mode=main&interval=1h&limit=1200`
- `GET /api/gex_snapshot?symbol=au&exchange=AUTO&contract_mode=main`
- `GET /api/kline_latest?symbol=au&exchange=AUTO&contract_mode=main&interval=1h`
- `WS /ws/stream?symbol=SHFE.au2608&exchange=AUTO&contract_mode=exact&interval=1h`

## 飞书通知（GEX 墙触达）

后台会监控收藏/主力池里的合约：当实时价格触达指定 GEX 墙位时，通过飞书机器人 webhook 推送一次通知（同一墙位有冷却时间，避免刷屏）。CP0（`gamma_flip`）只在图上展示，不发送飞书通知。

- `FEISHU_WEBHOOK_URL`：飞书自定义机器人 webhook（留空则使用代码内默认值）
- `FEISHU_GEX_HIT_ENABLED`：`1/0`，是否启用后台触达监控线程
- `FEISHU_GEX_HIT_NOTIFY_ENABLED`：`1/0`，是否真正发送飞书消息；设为 `0` 后只监控不通知
- `GEX_HIT_WALL_FIELD`：`strongest_wall`（默认）/ `closest_wall` / `strongest_call_wall` / `strongest_put_wall`
