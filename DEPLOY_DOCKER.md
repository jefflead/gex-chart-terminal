# Docker 部署指引（服务器）

## 1. 服务器准备

- 安装 Docker + Docker Compose 插件
- 服务器放行端口：示例用 `8012`（或者用 Nginx 反代到 80/443）

## 2. 上传项目

任选其一：

- 方式 A：服务器直接拉代码（推荐）
- 方式 B：本地打包后 scp 上传整个 `gex-chart-terminal` 目录

假设最终目录为：

```
/opt/gex-chart-terminal
```

## 3. 写服务器环境变量文件

在 `/opt/gex-chart-terminal` 下创建 `.env`（这是 docker-compose 读取用的，不是你本地那个开发 `.env`）：

```
TQ_USER=你的快期账号
TQ_PASS=你的快期密码

# 二选一：优先用完整 URL
TQ_PROXY_URL=

# 或者拆分填写
TQ_PROXY_SCHEME=http
TQ_PROXY_HOST=
TQ_PROXY_PORT=
TQ_PROXY_USERNAME=
TQ_PROXY_PASSWORD=

APP_PASSWORD=你自己设置的网页登录密码
APP_TRUSTED_IPS=83.229.127.69,140.245.66.98,158.180.89.179

PORT=8012
```

注意：

- 不要把真实账号密码写进代码仓库
- `APP_PASSWORD` 为空则不启用登录保护
- `APP_TRUSTED_IPS` 可配置免密白名单，支持逗号分隔多个 IP
- `TQ_PROXY_URL` 和拆分变量二选一即可；如果服务器能直连天勤，可以全部留空
- 程序会自动把代理同步给 `HTTP_PROXY`、`HTTPS_PROXY`、`ALL_PROXY`、`WS_PROXY`、`WSS_PROXY`

## 4. 启动

在服务器执行：

```bash
cd /opt/gex-chart-terminal
docker compose up -d --build
docker compose logs -f --tail=200
```

访问：

- `http://<服务器IP>:8012/`

## 5. 更新

```bash
cd /opt/gex-chart-terminal
docker compose down
docker compose up -d --build
```

## 6. 数据持久化

- 收藏数据会写入容器内 `/app/data/favorites.json`
- 已通过 compose 挂载到宿主机 `./data`，重启/更新不会丢
