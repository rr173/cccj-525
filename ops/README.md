# 运维参考：挂载应用在线版本切换（Hypercorn）

本目录包含题目场景的可运行参考实现与操作手册：

- [`mount_switch_service/OPERATIONS.zh-CN.md`](mount_switch_service/OPERATIONS.zh-CN.md)
  — 中文值班操作手册（查看版本、切换备用版本、失败/超时重试、下载与 HTTP/2
  同连接验证、排空与恰好一次 ASGI 关闭）。
- [`mount_switch_service/`](mount_switch_service/) — 报表（`/reports`，故障版
  `v2-new` 与备用 `v1-stable`）和检索（`/search`）ASGI 应用、服务入口
  `service.py`、启动/CLI 包装脚本、自签证书生成器与 HTTP/2 校验脚本。

核心库代码位于 `src/hypercorn/`：

- `mount_manager.py` / `mounts.py` / `middleware/hot_swap.py`：可热切换的挂载
  分发器与版本代生命周期、排空逻辑；
- `mount_control.py`：本机 Unix socket 控制 API；
- `mount_cli.py`：`hypercorn-mount` 命令（已注册为 console script）。

自动化验收：

```bash
cd /workspace
python3 -m pytest tests/asyncio/test_mount_switch.py -o addopts='' -q
```

文档：`docs/how_to_guides/mount_switch.rst`。
