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

## 项目结构

后端已按分层架构拆分（接口路径与响应字段保持不变）：

```
gex-chart-terminal/
├── main.py                  # 应用入口：仅做 app 装配 + lifespan 启动
├── app/
│   ├── core/
│   │   ├── config.py        # 环境变量 / .env 加载 / 路径常量 / 时间窗口解析
│   │   ├── state.py         # 全局缓存、锁、后台线程状态集中托管
│   │   └── security.py      # Token 校验、中间件、可信 IP
│   ├── services/
│   │   ├── utils.py         # 通用工具（归一化、数值清洗、时间计算）
│   │   ├── symbols.py       # 合约解析与磁盘缓存
│   │   ├── favorites.py     # 收藏与主力池
│   │   ├── options.py       # OpenVLab 签名请求 / 隐波偏度历史
│   │   ├── gex.py           # GEX 快照、墙位监控、后台预热
│   │   ├── market.py        # K 线序列与聚合
│   │   ├── seat.py          # 席位净仓与预热
│   │   ├── sixdim.py        # 六维数据采集与评分
│   │   ├── regime.py        # 支撑阻力研判（LLM 提示词与缓存）
│   │   └── stream.py        # WebSocket Hub
│   └── api/                 # 按领域分组的路由（system/market/gex/sixdim/seat/volatility/favorites/stream）
├── gex_core.py / sixdim_llm.py / sixdim_score.py / tq_service.py / indicators.py / symbol_resolver.py
├── tools/                   # 回测 / 参数优化 / 验证脚本（见下）
├── tests/                   # 测试脚本（见下）
├── web_ui/                  # 前端页面
└── data/                    # 本地缓存数据
```

说明：

- `.env` 的加载顺序有强约束：`app.core.config` 必须在 `tq_proxy` 导入前完成加载，`main.py` 顶部已按此顺序导入。
- 全局共享状态统一放在 `app/core/state.py`，避免拆分后循环导入。
- `main.py` 保留了一层向后兼容导出（`compute_series` / `svc` / `_auth_token` 等），供 `tools/` 与 `tests/` 下的脚本引用；这些符号的实际实现在 `app/` 子模块中。

### tools/ 与 tests/

根目录的一次性脚本已归类到这两个目录，脚本顶部都加了项目根路径引导，可直接运行：

```
tools/
├── backtest_ths_1h.py           # 1h 价量持仓信号 walk-forward 优化
├── backtest_ths_intraday.py     # 日内周期评估（依赖 backtest_ths_1h）
├── backtest_score_versions.py   # 三套多空评分版本对比
├── high_win_search.py           # 高胜率参数搜索
├── optimize_exit_1h.py          # 出场参数优化
├── optimize_ths_intraday.py     # 日内参数搜索
└── validate_symbol_filter.py    # 品种过滤验证

tests/
├── test_auth.py                 # 登录 cookie 校验（需 pytest）
├── test_entry_signal.py         # 入场信号评分
├── test_gex_oi_pcr.py           # 持仓量 PCR 计算
└── test_openvlab_history.py     # OpenVLab 历史周期解析
```

运行方式：

```powershell
python tools/backtest_ths_1h.py
python -m unittest discover -s tests -v          # unittest 风格测试
python -m pytest tests/ -q                        # 含 pytest 风格测试（需先装 pytest）
```

说明：回测脚本会把结果 JSON 写到项目根目录、缓存写到 `data/`，路径已锚定到项目根，从任意工作目录运行都不会错位。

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
