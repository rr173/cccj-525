# 报表/检索挂载在线版本切换 — 值班操作手册

本目录是针对题目场景的可运行参考部署：同一个单 asyncio worker 的 Hypercorn
进程挂载了两个 ASGI 应用——报表（`/reports`）和检索（`/search`）。报表新版
`v2-new` 上线后，**创建报表**返回 503，而正在进行的报表下载和检索正常。
本方案在**原服务进程、原监听地址**内把 `/reports` 挂载切换到已配置的备用版本
`v1-stable`，不重启 worker、不换监听端口、不断开下载中的客户端。

实现位于 Hypercorn 包内：

- `src/hypercorn/mount_manager.py`：`MountManager`（稳定根 ASGI 应用）、
  `MountGeneration`（带独立 ASGI lifespan 状态的版本代）、切换与排空逻辑；
  `hypercorn/mounts.py` 与 `src/hypercorn/middleware/hot_swap.py` 提供别名。
- `src/hypercorn/mount_control.py`：本机 Unix socket 上的 HTTP/JSON 控制接口。
- `src/hypercorn/mount_cli.py`：`hypercorn-mount` 命令行（`python -m hypercorn.mount_cli`）。
- `src/hypercorn/asyncio/run.py`、`src/hypercorn/config.py`、
  `src/hypercorn/__main__.py`：`mount_control_socket` 配置与 `--mount-control-socket`
  参数接线（仅支持单 worker asyncio）。
- `tests/asyncio/test_mount_switch.py`：覆盖全部语义的验收测试。

## 1. 启动服务

需要已安装 Hypercorn 及其依赖（本仓库可 `pip install -e /workspace`）。

纯 HTTP（验证 HTTP/1.1 与基本流程）：

```bash
cd /workspace/ops/mount_switch_service
./run.sh
# 默认监听 127.0.0.1:8080，控制 socket /tmp/hypercorn-mount-control.sock
```

HTTPS + HTTP/2（验证“已打开的 HTTP/2 连接上新请求也走备用版本”）：

```bash
cd /workspace/ops/mount_switch_service
python3 make_cert.py                      # 生成本机自签证书 demo-server.pem/.key.pem
MOUNT_CONTROL_SOCKET=/tmp/hypercorn-mount-control-tls.sock \
BIND=127.0.0.1:8443 \
TLS_CERT=$PWD/demo-server.pem TLS_KEY=$PWD/demo-server.key.pem \
./run.sh
```

生产中控制 socket 建议放在 `/run/hypercorn/mount-control.sock`（先建好目录并
限定属主/权限，socket 默认 `0600`，可用 `--mount-control-socket-mode 0660`
配合组）。环境变量 `MOUNT_CONTROL_SOCKET` 同时被 `ctl.sh`/CLI 读取。

## 2. 查看各挂载当前接收请求的版本

```bash
./ctl.sh list
# MOUNT    CURRENT       IN-FLIGHT  DRAINING  VERSIONS
# reports  v2-new                 0  -         v2-new, v1-stable, v3-broken, v4-slow *
# search   search-v1            0  -         search-v1 *

./ctl.sh list --json
```

等价的 curl（值班机上执行）：

```bash
curl -sS --unix-socket /tmp/hypercorn-mount-control.sock http://localhost/mounts
curl -sS --unix-socket /tmp/hypercorn-mount-control.sock http://localhost/mounts/reports
```

`current_version` 就是此刻新请求实际进入的应用版本；`draining` 列出正在
排空的旧版本及其在途请求数。

## 3. 确认故障现象

```bash
curl -sS http://127.0.0.1:8080/reports/version     # {"version":"v2-new",...}
curl -sS -i -X POST http://127.0.0.1:8080/reports/create
# HTTP/1.1 503 ... {"error":"report_create_unavailable","version":"v2-new"}
curl -sS 'http://127.0.0.1:8080/search/query?q=季度报表'   # 检索正常
```

## 4. 切换到已配置的备用版本（核心操作）

先制造一条仍在传输的旧下载（约 6 秒，模拟大报表下载）：

```bash
curl -sS -N http://127.0.0.1:8080/reports/download/INC-001 -o /tmp/report-v2.bin &
```

执行切换（备用版本必须先完成自己的 ASGI startup 并显式上报
`lifespan.startup.complete`，之后才会发布指针）：

```bash
./ctl.sh switch reports v1-stable --json
# {"ok": true, "mount": "/reports",
#  "previous_version": "v2-new", "current_version": "v1-stable",
#  "old_shutdown": "pending", ...}
echo $?   # 0 表示切换已提交：从此刻起新请求由 v1-stable 处理
```

也可以用 curl：

```bash
curl -sS --unix-socket /tmp/hypercorn-mount-control.sock \
  -X POST -H 'Content-Type: application/json' \
  -d '{"version":"v1-stable"}' \
  http://localhost/mounts/reports/switch
```

切换后立即验证：

```bash
curl -sS http://127.0.0.1:8080/reports/version     # version=v1-stable，state_epoch 是 v1 启动时建立的
curl -sS -X POST http://127.0.0.1:8080/reports/create   # 201 created, version=v1-stable
curl -sS 'http://127.0.0.1:8080/search/version'     # 仍是 search-v1，状态不变
wait %1                                            # 旧下载完整结束
tail -c 80 /tmp/report-v2.bin                      # 末尾含 served_by=v2-new
```

等待旧版本排空并执行**唯一一次** ASGI 关闭：

```bash
./ctl.sh wait reports --timeout 30
./ctl.sh list                                      # draining 为空，reports 当前 v1-stable
```

服务日志中可看到严格顺序：

```
[apps:reports:v2-new] download_finished ... elapsed=6.01s
[apps:reports:v2-new] lifespan.shutdown ... (shutdowns=1)
[INFO] mount /reports old generation v2-new drained and shut down
```

## 5. 启动失败 / 超时：操作失败，当前版本继续服务，可再次切换

演示中注册了两个“坏备用”：`v3-broken`（启动时显式发送
`lifespan.startup.failed`）和 `v4-slow`（从不报告启动完成）。

```bash
./ctl.sh switch reports v3-broken --json ; echo "rc=$?"   # rc=4，控制接口 HTTP 422
./ctl.sh switch reports v4-slow --timeout 0.3 --json ; echo "rc=$?"  # rc=5，HTTP 504
./ctl.sh list                                             # reports 仍为 v2-new
curl -sS -X POST http://127.0.0.1:8080/reports/create     # 仍是 503（当前版本继续接收）
./ctl.sh switch reports v1-stable --json                  # 值班员再次发起切换，成功 rc=0
```

失败候选会被丢弃并取消其启动任务；只有成功启动的候选才会原子替换活动指针。

## 6. HTTP/2 同一连接上的新请求

TLS 模式（8443，ALPN 协商 h2）下运行一键校验脚本，它会在**同一个
httpx HTTP/2 客户端/连接**上完成“旧版本基线 → 挂起旧下载 → 控制切换 →
同连接新请求验证 v1 → 旧下载完成 → 旧版本排空”的全过程：

```bash
python3 h2_check.py \
  --base-url https://127.0.0.1:8443 \
  --socket /tmp/hypercorn-mount-control-tls.sock \
  --cert $PWD/demo-server.pem
# 末尾输出：ALL H2 SWITCH CHECKS PASSED
```

## 7. 阻断式切换（可选）

`switch --wait` 会一直等到旧代所有在途响应发完、应用调用结束并完成
`lifespan.shutdown` 后才返回成功；不加 `--wait` 时命令在提交点返回，旧代
在后台排空（推荐值班流程，避免长下载拖住切换命令）：

```bash
./ctl.sh switch reports v1-stable --wait --drain-timeout 30 --json
```

## 8. 停止服务

在运行 `./run.sh` 的终端按 `Ctrl-C`（Hypercorn 会触发优雅关闭，
`graceful_timeout=60s` 足以等演示下载结束）；或：

```bash
pkill -f 'mount_switch_service/service.py'   # 注意不要在含同样字符串的 shell 里直接用 -f 自杀
```

## 9. 自动化验收

```bash
cd /workspace
python3 -m pytest tests/asyncio/test_mount_switch.py -o addopts='' -q
# 3 passed：
#  - TLS+HTTP/2 全链路叙事（失败/超时/重试、同连接新流、下载排空、状态隔离、恰好一次关闭）
#  - HTTP/1.1 下 switch --wait 阻塞到旧下载完成
#  - MountManager 路径/root_path/状态语义直测
```

## 10. 接入真实报表/检索应用

把 `service.py` 中 `build_manager()` 的 `apps` 换成真实 ASGI 应用即可；
版本可以是实例、async ASGI 函数、类、零参工厂或导入字符串
（`"your_package.reports:ReportV1App"`）。建议把“已知良好备用”写进部署
配置并在进程启动时设为 `current`，因为控制切换只改变运行中进程，不回写
配置文件；进程重启后仍按配置启动。多 worker 部署不在本方案范围内
（控制状态是进程内的；题目明确为 Linux 单 asyncio worker）。

## 语义保证对照

| 要求 | 实现位置/验证 |
| --- | --- |
| 原进程、原监听地址生效 | 控制 socket 只驱动进程内 `MountManager` 指针，不重启、不重新绑定 |
| 查看各挂载当前版本 | `GET /mounts`、`hypercorn-mount list` |
| 切回已配置备用版本 | `POST /mounts/<name>/switch {"version": "..."}`、`switch <mount> <version>` |
| 备用显式启动成功才收请求 | `LifespanSession.start` 等待 `lifespan.startup.complete` + 超时门控 |
| 启动失败/超时返回失败且当前版本继续、可重试 | 异常映射 422/504 与 CLI 非零；提交在启动成功之后；验收测试覆盖 |
| 成功后新请求（含旧 HTTP/2 连接新流）走备用 | 每请求按当前指针分派；根应用对象连接级稳定；h2 验收断言同一客户端端口 |
| 检索与 URL/挂载语义不变 | 独立 slot；匹配/`root_path` 与 `DispatcherMiddleware` 一致；验收断言 |
| 就绪/退出等待期间下载与检索完整完成 | 启动/排空均为后台协程，事件循环继续服务；在途请求固定旧代 |
| 已交给原应用的请求处理到结束 | 分派时捕获 `Generation` 引用，计数器包裹调用 |
| 旧/新/检索各见各自启动状态 | 每代独立 lifespan `state`，请求 scope 替换为该代 state 副本 |
| 旧下载传输中也能完成切换、同连接新请求得备用响应 | 提交不等排空；`h2_check.py` 与 pytest 覆盖 |
| 旧应用响应发完、调用结束后才执行一次 ASGI 关闭 | `in_flight` 归零 → reaper 调 `session.shutdown`，`shutdown_sent`/缓存任务保证一次 |
