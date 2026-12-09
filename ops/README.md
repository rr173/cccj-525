# 运维参考：Hypercorn 在线热切换场景

本目录包含两个题族场景的可运行参考实现与中文值班操作手册：

- [`uds_path_switch_service/OPERATIONS.zh-CN.md`](uds_path_switch_service/OPERATIONS.zh-CN.md)
  — **Unix 域套接字监听路径集合在线迁移**（本任务）：单 asyncio worker 的
  Hypercorn 通过多条 UDS 提供 HTTP；值班员一次提交完整目标路径集合，原子完成
  “部分旧路径 → 新路径、保留共用路径”的迁移。覆盖占用冲突整体失败与候选
  回滚、失败候选请求不进应用、共用路径持续流量零中断、退出路径大文件下载
  排空、路径被其他进程接手后的服务连续性。
  - `uds_path_switch_service/service.py` — 带 `/ping`、`/stats`、
    `/download`（慢传输 + 尾标记）的演示 ASGI 服务入口；
  - `run.sh` / `ctl.sh` — 启动脚本与 `hypercorn-path` CLI 包装；
  - `target-paths.example.txt` — 完整目标集合文件示例；
  - `e2e_check.py` — 真实子进程黑盒叙事校验（占用者/接管者均为真实 UDS
    服务，含 594 次共用路径新连接压测）。
- [`mount_switch_service/OPERATIONS.zh-CN.md`](mount_switch_service/OPERATIONS.zh-CN.md)
  — 报表/检索挂载应用的在线版本切换（同题族的挂载维度场景）。

核心库代码位于 `src/hypercorn/`：

- 监听路径集合迁移（本任务）：
  - `path_manager.py` / `uds_path_manager.py`：`PathSetManager`（两阶段原子
    提交、候选预绑定、摘除即释放、在途连接保留）；
  - `path_control.py` / `uds_path_control.py`：本机 UDS 上的 HTTP/JSON
    控制 API；
  - `path_cli.py` / `uds_path_cli.py`：`hypercorn-path` 命令
    （`python -m hypercorn.path_cli`）；
  - `path_switch.py`：特性门面重导出；
  - `asyncio/run.py`、`config.py`、`__main__.py`：`path_control_socket`
    配置与 `--path-control-socket` 接线。
- 挂载版本切换：
  - `mount_manager.py` / `mounts.py` / `middleware/hot_swap.py`：可热切换的
    挂载分发器与版本代生命周期、排空逻辑；
  - `mount_control.py`：本机 Unix socket 控制 API；
  - `mount_cli.py`：`hypercorn-mount` 命令（已注册为 console script）。

自动化验收：

```bash
cd /workspace
# UDS 监听路径集合迁移（5 passed）
PYTHONPATH=/workspace/src \
  python3 -m pytest tests/asyncio/test_uds_path_switch.py -o addopts='' -q
# 挂载版本切换（4 passed）
PYTHONPATH=/workspace/src \
  python3 -m pytest tests/asyncio/test_mount_switch.py -o addopts='' -q
# 黑盒端到端叙事
python3 ops/uds_path_switch_service/e2e_check.py
```

文档：`docs/how_to_guides/uds_path_switch.rst` 与
`docs/how_to_guides/mount_switch.rst`。
