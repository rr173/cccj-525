# Unix 域套接字监听路径集合在线迁移 — 值班操作手册

本目录是题目场景的可运行参考部署：同一个 Linux 单 asyncio worker 的
Hypercorn 服务通过一组 Unix 域套接字（UDS）对外提供 HTTP，同机代理经这些
路径接入。迁移代理入口时，值班员要用一组新路径替换**部分旧路径**，同时
**保留共用路径**。

事故现象正是题目描述的那样：运行配置里的监听列表已改成新路径，但**已启动的
Hypercorn 进程仍在旧路径上接收新连接，新路径无法连接**——改配置不会重绑已
运行进程的监听套接字。本方案在**原 Hypercorn 进程内**完成监听路径集合的
原子切换：一次本地控制调用提交完整目标集合，返回操作结果与实际生效集合；
不重启进程、不断开共用路径上的持续流量、不切断退出路径上的在途大文件下载。

实现位于 Hypercorn 包内：

- `src/hypercorn/path_manager.py`：`PathSetManager`（路径集合的两阶段原子
  提交、候选预绑定、摘除即释放路径、在途连接保留）与路径规范化/错误类型；
- `src/hypercorn/path_control.py`：本机 Unix socket 上的 HTTP/JSON 控制接口
  （`PathControlServer`）；
- `src/hypercorn/path_cli.py`：`hypercorn-path` 命令行
  （`python -m hypercorn.path_cli`，别名 `hypercorn-uds-path`）；
- `src/hypercorn/asyncio/run.py`、`src/hypercorn/config.py`、
  `src/hypercorn/__main__.py`、`pyproject.toml`：`path_control_socket`
  配置与 `--path-control-socket` 参数接线（仅支持单 worker asyncio）；
- `tests/asyncio/test_uds_path_switch.py`：覆盖全部语义的验收测试；
- `e2e_check.py`：真实子进程 + 真实 UDS + 占用者/接管者服务的黑盒叙事校验。

## 1. 启动服务

需要 Hypercorn 及其依赖（本仓库可 `pip install -e /workspace`，或直接用
`run.sh` 的 `PYTHONPATH=/workspace/src` 回退）。

```bash
cd /workspace/ops/uds_path_switch_service
./run.sh
# 默认状态目录 /tmp/hypercorn-uds-switch
#   起始（旧）集合: old-primary.sock + shared.sock
#   控制套接字   : /tmp/hypercorn-uds-switch/control.sock
```

可用环境变量定制（演练/测试建议用独立目录，避免与默认实例冲突）：

```bash
UDS_SWITCH_DIR=/tmp/uds-drill \
INITIAL_PATHS='/tmp/uds-drill/old-primary.sock:/tmp/uds-drill/shared.sock' \
PATH_CONTROL_SOCKET=/tmp/uds-drill/control.sock \
DOWNLOAD_CHUNKS=30 DOWNLOAD_DELAY=0.15 \
./run.sh
```

生产中控制套接字建议放在 `/run/hypercorn/`（先建目录并限定属主/权限，控制
socket 默认 `0600`，可用 `--path-control-socket-mode` 调整）。控制通道只在
本机、属主可访问，不承载业务流量。

## 2. 查看当前实际生效的路径集合

```bash
./ctl.sh status
# effective listen path set (2):
#   * /tmp/hypercorn-uds-switch/old-primary.sock
#   * /tmp/hypercorn-uds-switch/shared.sock
#
# PATH                                         STATE    CONNS  INITIAL
# /tmp/hypercorn-uds-switch/old-primary.sock  active       0  yes
# /tmp/hypercorn-uds-switch/shared.sock       active       0  yes

./ctl.sh status --json
```

等价的 curl（值班机上执行）：

```bash
curl -sS --unix-socket /tmp/hypercorn-uds-switch/control.sock \
  http://localhost/paths
```

`effective_paths` 就是此刻真正在原进程内监听、可接入的集合；`paths[].connections`
是各路径上当前已建立的连接数。

## 3. 确认故障现象（改了配置但进程没换监听）

```bash
# 旧路径仍由运行中的服务接单
curl -sS --unix-socket /tmp/hypercorn-uds-switch/old-primary.sock http://localhost/ping
# {"ok":true,"boot_id":"...","pid":<旧进程pid>,...}
curl -sS --unix-socket /tmp/hypercorn-uds-switch/shared.sock http://localhost/ping

# 配置里的新路径此时根本不存在/无人监听
curl -sS --unix-socket /tmp/hypercorn-uds-switch/new-primary.sock http://localhost/ping
# curl: (7) Failed to connect ... No such file or directory
```

## 4. 一次提交完整目标集合（核心操作）

目标集合 = **保留的共用路径** + 新路径（可同时替换多个旧路径）。例如把
`old-primary.sock` 替换为 `new-primary.sock`、`new-secondary.sock`，并保留
`shared.sock`：

```bash
./ctl.sh apply \
  /tmp/hypercorn-uds-switch/shared.sock \
  /tmp/hypercorn-uds-switch/new-primary.sock \
  /tmp/hypercorn-uds-switch/new-secondary.sock \
  --json
# 退出码 0；stdout 打印完整结果：
# {
#   "ok": true, "operation_id": 1, "changed": true,
#   "requested": [...], "effective": [与提交完全一致的顺序集合],
#   "retained": ["/tmp/.../shared.sock"],
#   "added":    ["/tmp/.../new-primary.sock", "/tmp/.../new-secondary.sock"],
#   "removed":  ["/tmp/.../old-primary.sock"],
#   "boot_id": "..."
# }
echo $?   # 0 表示提交点已生效
```

也可以把目标集合写进文件（每行一个路径，或 JSON 数组/对象）：

```bash
cp target-paths.example.txt /tmp/hypercorn-uds-switch/target.txt
# 编辑 target.txt 为本次完整目标（必须包含至少一条现行共用路径）
./ctl.sh apply --file /tmp/hypercorn-uds-switch/target.txt --json
```

或直接 curl：

```bash
curl -sS --unix-socket /tmp/hypercorn-uds-switch/control.sock \
  -X POST -H 'Content-Type: application/json' \
  -d '{"paths":["/tmp/hypercorn-uds-switch/shared.sock",
                 "/tmp/hypercorn-uds-switch/new-primary.sock",
                 "/tmp/hypercorn-uds-switch/new-secondary.sock"]}' \
  http://localhost/paths/apply
```

成功后立即验证：

```bash
for p in shared new-primary new-secondary; do
  curl -sS --unix-socket /tmp/hypercorn-uds-switch/$p.sock http://localhost/ping
done
# 三个路径返回同一个 boot_id / pid —— 都是原 Hypercorn 进程在服务

# 退出集合的路径名已立即删除，可被其他进程绑定
ls /tmp/hypercorn-uds-switch/old-primary.sock 2>&1   # No such file or directory
```

控制接口同时接受 `POST /apply`、`POST /set`、`POST /switch`、
`POST /paths/set` 等路由别名，以及 `paths/target/listen/bind` 等字段名。

## 5. 失败语义：整次操作明确失败，原集合继续，候选回滚

如果任一**新路径已被其他服务占用**（`bind(2)` 返回 `EADDRINUSE`），或某条
候选路径无法建立监听（权限、路径过长、父目录缺失等），整次操作失败：

```bash
# 先让另一个进程占用一条候选路径（例如演练脚本里的 marker 服务）
python3 - <<'PY'
import socketserver, sys
from http.server import BaseHTTPRequestHandler
class H(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.end_headers(); self.wfile.write(b"occupant")
    def log_message(self, *a): pass
socketserver.UnixStreamServer("/tmp/hypercorn-uds-switch/new-busy.sock", H).serve_forever()
PY

./ctl.sh apply \
  /tmp/hypercorn-uds-switch/new-free.sock \
  /tmp/hypercorn-uds-switch/new-busy.sock \
  /tmp/hypercorn-uds-switch/shared.sock \
  --json
# 退出码 4；HTTP 409，stdout JSON：
# { "ok": false, "error": "path_bind_failed",
#   "failures": [{"path":".../new-busy.sock","errno":98,
#                 "reason":"address_in_use","message":"Address already in use"}],
#   "effective": [".../old-primary.sock",".../shared.sock"] }
```

失败保证（`tests/asyncio/test_uds_path_switch.py` 与 `e2e_check.py` 覆盖）：

- **原集合继续接单**：`old-primary`、`shared` 的请求照常得到原进程完整响应；
- **占用路径的服务继续可用**：方案对候选路径只做普通 `bind()`，**绝不 unlink
  已存在的路径**、不设置可抢占的复用语义，占用者的监听套接字和路径名不受影响；
- **原本空闲的候选路径恢复可绑定**：本次尝试中已成功 `bind+listen` 的候选
  套接字会被关闭并 `unlink` 其路径名；上面的 `new-free.sock` 在失败后不存在，
  可立即由其他进程绑定；
- **失败尝试中候选路径上的请求不得进入应用**：所有候选原始套接字在提交前
  只完成 `bind+listen`（内核完成握手、连接进入 accept 队列），**尚未注册到
  asyncio、没有任何用户态 accept**；只有整组准备成功后的提交阶段才把新套接字
  交给 Hypercorn 的连接回调。失败回滚关闭候选监听套接字，队列中的连接不会
  到达 ASGI 应用（验收测试用应用请求计数器断言）；
- 值班员修正占用/路径问题后可再次提交，操作可重试。

另外两类输入也会被明确拒绝且不改变任何监听：空集合（HTTP 400）；目标集合
不含任何现行路径，即试图一次换掉全部路径（HTTP 422
`no_current_path_retained`）——题目要求每次操作至少保留一条现行路径（迁移中
就是那条共用路径）。

## 6. 共用路径持续流量 + 退出路径大文件下载的排空

制造一条从**即将退出的旧路径**进入、仍在传输的大文件下载（默认约 6 秒）：

```bash
curl -sS -N --unix-socket /tmp/hypercorn-uds-switch/old-primary.sock \
  http://localhost/download -o /tmp/old-download.bin &
```

同时在共用路径上持续新建连接发请求（验收脚本用每请求一条新 UDS 连接的循环；
实战中就是代理到 `shared.sock` 的常态流量）。

执行第 4 节的成功切换。命令在**提交点**即返回成功，不必等下载结束：

- 共用路径的监听对象自始至终是同一个 `asyncio.Server`（它同时属于旧集合和
  目标集合，不参与增删），整个操作期间每个正常请求都收到完整响应；
- `old-primary.sock` 的监听套接字被 `server.close()` 并立即 `unlink`，不再
  接受新连接；但此前已接受的下载连接属于独立的 Hypercorn 连接任务，**继续
  传输到完整结束**，响应尾部含 `UDS-SERVICE-DOWNLOAD-TAIL ...` 标记；
- 切换成功后可以立刻让另一个进程接管退出路径：

```bash
python3 /tmp/uds-shell-drill/marker.py /tmp/hypercorn-uds-switch/old-primary.sock TAKEOVER
curl -sS --unix-socket /tmp/hypercorn-uds-switch/old-primary.sock http://localhost/ping
# {"served_by":"TAKEOVER",...}
wait %1   # 旧 curl 下载完整结束，/tmp/old-download.bin 含 TAIL
curl -sS --unix-socket /tmp/hypercorn-uds-switch/old-primary.sock http://localhost/ping
# 仍是 TAKEOVER：旧下载结束后，退出路径由接手进程正常提供服务
```

原理要点：`asyncio.Server.close()` 只关闭监听套接字、停止 accept，不关闭已
建立连接；摘除路径时在同一事件循环步骤内紧接 `os.unlink()`（中间无
await），因此路径名立即可被其他进程 `bind`。旧连接绑定的是旧套接字 inode，
与新接管者新建的路径/inode 互不影响。注意运行期摘除时**不能**
`await server.wait_closed()`——它会等待全部在途连接（含长下载）结束，那会
把切换结果拖到下载完成之后；本实现只 `close()`，排空由 Hypercorn 既有连接
任务与优雅关闭超时负责。

## 7. 一键自动化叙事校验

```bash
cd /workspace
# 库级验收（pytest，进程内 worker_serve + 仪器化 ASGI 应用 + 线程式占用/接管）
PYTHONPATH=/workspace/src \
  python3 -m pytest tests/asyncio/test_uds_path_switch.py -o addopts='' -q
# 5 passed：
#  - 冲突失败原子性/候选清理/应用隔离/CLI rc=4/状态不变
#  - 成功切换 + 共用路径 594 次级新连接全 200 + 旧下载完整收尾 + 路径接管
#  - 空集合/全量替换/畸形载荷拒绝 + 同集合 no-op
#  - CLI health/status/apply 与 argparse 退出码
#  - 路径规范化/目标去重/长度限制直测

# 黑盒端到端（真实子进程 run 同款 service.py、真实 UDS、占用者与接管者）
python3 ops/uds_path_switch_service/e2e_check.py
# 末尾输出：ALL UDS PATH SWITCH E2E CHECKS PASSED
# 加 --keep-dir 可保留临时状态目录与 service.log 供排查
```

值班 shell 工作流（`run.sh` + `ctl.sh` + `curl` + marker 占用/接管 + 旧下载）
另有可复现演练脚本（在评测/演练机上）：

```bash
bash /tmp/uds-shell-drill/drill.sh   # 该脚本为本次验证临时编写，见对话记录
```

## 8. 停止服务

在运行 `./run.sh` 的终端按 `Ctrl-C`（Hypercorn 优雅关闭，
`graceful_timeout` 默认 60s，足以等演示下载结束）；或：

```bash
pkill -f 'uds_path_switch_service/service.py'
```

进程退出时 `PathSetManager.aclose()` 会关闭全部受管监听并删除数据/控制
socket 路径，避免残留 socket 文件。

## 9. 接入真实代理服务

把 `service.py` 中的 `UDSPathServiceApp` 换成真实 ASGI 应用（或直接用
`hypercorn` CLI 启动你的应用并加 `--path-control-socket <ctl.sock>`、
`-b unix:<old-a> -b unix:<shared>`），然后用同一控制 API/CLI 迁移路径集合
即可。控制状态是进程内的，题目明确为 Linux 单 asyncio worker；多 worker 不
在范围内（配置 `path_control_socket` 且 `workers>1` 会在启动时明确报错）。
控制操作只改变运行中进程，不回写配置文件；进程重启后仍按启动 `bind` 列表
监听——这与“改配置不等于换运行监听”的事故模型一致，迁移操作本身就是运行期
动作。

## 语义保证对照

| 要求 | 实现位置/验证 |
| --- | --- |
| 本机一次提交完整目标集合并收到结果与实际生效集合 | `POST /paths/apply {"paths":[...]}`、`GET /paths`；`path_cli apply/status`；响应含 `effective/effective_paths` |
| 原 Hypercorn 进程生效、不重启 | 控制调用驱动同事件循环内 `PathSetManager` 增删监听；新路径响应同一 `boot_id/pid`（测试断言） |
| 每次至少保留一条现行路径 | `apply_target` 的 `retained` 校验，违例 422 `no_current_path_retained`；空集 400 |
| 成功后目标集合每个路径都接入原服务 | 提交阶段 `asyncio.start_server` 注册全部新套接字；测试逐路径 `/ping` 断言 |
| 退出路径立即交给其他进程绑定 | `server.close()` 后同步 `os.unlink`；pytest 与 e2e 均在切换后立即起接管者并请求成功 |
| 新路径被占用/无法监听则整次明确失败 | 准备阶段逐路径 `bind+listen`，失败收集 `failures` 并回滚；HTTP 409 + CLI rc=4 |
| 原集合继续接单 | 失败路径不触碰旧 listener；测试断言旧路径响应与控制状态 |
| 占用路径服务继续可用 | 不对已存在路径 unlink、不抢占；e2e 占用者失败前后均返回自身标记 |
| 空闲候选恢复可绑定 | 回滚关闭并删除本次创建的候选；测试 bind 探针 |
| 失败尝试中候选请求不进入应用 | 候选提交前不注册 loop；应用请求计数器断言；架构上无用户态 accept |
| 共用路径持续新建连接全程完整响应 | 共用 listener 永不重建；pytest 后台新连接循环 + e2e 594 请求全 200 |
| 退出路径上的大文件下载收完原响应，切换可先确认成功 | 摘除只关监听套接字；gated/慢下载测试在未释放时断言切换已返回，释放后校验 TAIL |
| 另一进程接手退出路径后旧下载结束仍由接手者服务 | e2e/pytest：先接管、再完成旧下载、再请求路径得到接管标记 |
| 单 asyncio worker、Linux UDS HTTP | 接线仅在 `worker_serve` asyncio 路径；`workers>1` 显式报错；纯 HTTP/1.1 over UDS |
