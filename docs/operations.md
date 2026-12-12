# M2 操作手册

## 权限和路径

本包只用于工程审核。独立目录不能是 M1、Bot1、Bot2 或 Hermes 目录，不复用它们的虚拟环境、凭据、配置和日志。网络使用继承的环境设置和系统信任链。脚本不改代理，不提供绕过 HTTP 451、认证或计费限制的选项。以下命令假定 Linux、Python 3.12+、系统 libzstd、Git 和 OpenSSH。远程短测需有足够的私有磁盘空间。

### 本机接续

在已配置 SSH 别名 `kk-cf` 的工作站，先进入解包根目录。使用新的目录名。

```bash
sha256sum -c SHA256SUMS
git clone source-history.bundle m2-source
cd m2-source
git rev-parse HEAD
bash scripts/sony_readonly.sh
```

先确认 hostname 是预期索尼设备。检查 CPU、内存、目标文件系统、DNS、代理存在性、NTP、服务名及 M1 文件路径。服务名只匹配常用名称，查无结果记为未知。控制脚本不提取代理口令，不写入远端。M1 目录检测仅检查已知父路径，不将附件中的历史路径当作现状。

`bash scripts/local_continue.sh` 会再做只读探测，之后在索尼 HOME 下用 mktemp 分配全新私有目录，传送当前 Git 归档，建立 data、diagnostics 和 .venv，执行测试，输出实际目录名。它不会启用服务。进入输出的全新目录后运行 `bash scripts/sony_short.sh`，会执行参考源可达性检查、48 秒双进程短测、两档重写、崩溃测试和预算。仅检查后续实际报表，进程退出成功不代表有真实行情。若依赖不可下载，使用获准的本地 wheel 源，保持版本 16.0。站点不可达或拒绝访问时保留诊断，禁止更换出口规避限制。任何阶段都不将 Binance 视为结算源。

### 离线审核

以下命令在由 bundle 克隆的目录执行。每次新建输出目录，示例中的 evidence 是解包根目录内的同级文件夹。原始数据请保留只读副本。SQLite 只读连接仍可能在工作副本生成 shm 和 wal 辅助文件。

```bash
bash scripts/bootstrap.sh
source .venv/bin/activate
export PYTHONPATH=src
python scripts/review.py ../evidence/live local-data/live-review
python scripts/review.py ../evidence/isolation local-data/isolation-review
python scripts/review.py ../evidence/resumed local-data/resumed-review
python -m m2.cli audit ../evidence/short --verify
python benchmarks/recovery.py local-data/recovery
python benchmarks/recorded.py ../evidence/live/raw local-data/zstd1 zstd1
python benchmarks/recorded.py ../evidence/live/raw local-data/zstd3 zstd3
```

回放时 L1 检查输出设备余量。资源、时间戳、生成的会话编号和压缩后大小会随主机及运行时变化。复核应比较原始字节、事件计数、关联字段和失败原因。L0 完整性审计与全程严格回放的门槛不同。只要有退出订阅或断线记录，旧版全程严格回放可能拒绝该会话。不得将探索性读取解释成连续有效。

## 服务模板，仅供批准部署后使用

三份 services/m2-*.service 模板针对用户级 systemd。模板使用 %h/m2-review 占位，需在模板副本中统一替换为实际新目录。保持三份路径一致，预先建好空的 data/session 并创建空文件 data/session/.m2-only，或者先单独让 L0 初始化全新目录。不要给任意已有数据目录补这个标记。先运行 systemd-analyze --user verify，确认服务环境继承的授权网络设置与命令行一致。模板无 Install 段，不会开机自启。未在索尼安装或运行。当前授权只使用短测脚本。

- 批准部署后先启动 m2-l0，再启动 m2-l1 与 m2-monitor。L1 没有对 L0 的服务依赖。每个服务独立 Restart=on-failure，五分钟最多四次启动。命令行前台进程用 SIGTERM 或 Ctrl-C。
- 观察 data/session 下的 l0.json、derived/l1.json、derived/quality.json 和 health.json。独立看守程序每十秒检查一次，心跳超十五秒、队列逼近上限、磁盘和服务失败写入日志与 journal。用 systemctl --user status 和 journalctl --user -u m2-l0.service 查询。日志文件每个 4 MiB、五个备份。未配置对外发送告警。
- 正常停止先停 monitor，再执行 systemctl --user stop m2-l0。等 l0.json 显示 stopped，核对同一 session 的 committed 与 derived/l1.json 的 seq，追平后再执行 systemctl --user stop m2-l1。保留原始根、Manifest 和派生库。不使用按名称批量杀进程。
- 只重启 L1 时用 systemctl --user restart m2-l1，核查最后检查点及原始 SHA。只重启 L0 会开始全新会话，重建连接、订阅和盘口，禁止跨会话拼接收益。对持续失败先查磁盘、队列、网络、时钟与权限，禁止循环重试被拒绝的接口。
- 异常断电后，先冻结该 M2 目录做副本，在副本运行 `python -m m2.cli audit PATH/raw --verify` 和 `python -m m2.cli recover PATH/raw --full-scrub`，再审计。recover 改动指定副本的 Manifest。PREPARED 用原始摘要核验完成提交，未知段留在原位置隔离。不可用事后哈希补造录制证明。中断会话的尾部未知。L1 损坏时保留原派生库，改用新目录从头回放。
- 回滚时停完三个 M2 单元，保留新数据与日志。用 bundle 克隆另一目录并在其中 checkout --detach 801e8fe569523ab3eb31e1c090d48da54805409a，另建虚拟环境和数据根。旧版没有现有服务入口，不得将现有单元指向旧代码继续写入。核对历史格式兼容性后仅离线读取。没有删除、覆盖 M1 或调整现有生产服务的步骤。
