# M2 操作手册

当前审核入口为[第四阶段说明](phase4.md)。旧版验包和操作示例只供历史追溯。正式试录仍未批准。

## 权限和路径

本包只用于工程审核。独立目录不能是 M1、Bot1、Bot2 或 Hermes 目录，不复用它们的虚拟环境、凭据、配置和日志。网络使用继承的环境设置和系统信任链。脚本不改代理，不提供绕过 HTTP 451、认证或计费限制的选项。以下命令假定 Linux、Python 3.12+、系统 libzstd、Git 和 OpenSSH。远程短测需有足够的私有磁盘空间。

### 本机接续

在已配置 SSH 别名 `kk-cf` 的工作站，先进入解包根目录。使用新的目录名。

```bash
LC_ALL=C shasum -a 256 -c SHA256SUMS
work=$(mktemp -d)
git clone source-history.bundle "$work/m2-source"
test "$(git -C "$work/m2-source" rev-parse HEAD)" = "$(cat GIT_COMMIT.txt)" || exit 1
cd "$work/m2-source"
bash scripts/sony_readonly.sh
```

先确认 hostname 是预期索尼设备。检查 CPU、内存、目标文件系统、DNS、代理存在性、NTP、服务名及 M1 文件路径。服务名只匹配常用名称，查无结果记为未知。控制脚本不提取代理口令，不写入远端。M1 目录检测仅检查已知父路径，不将附件中的历史路径当作现状。

本轮 Sony 的 HOME 所在卷低于保留线。脚本限定主机返回 kk，要求 /mnt/data/kk 可写且物理路径一致、可用空间超过 32 GiB。新目录为 /mnt/data/kk/m2-review.XXXXXXXX，权限 0700。禁止在 M1、原始取证目录或已存在的数据目录运行。测试临时文件也放在新目录的 local-data/tmp，保护门槛不变。Mac 支持在本机运行回归和回放，开机标识取 kern.bootsessionuuid。Linux 继续使用内核 boot_id。

如需复现独立准备，先在 Mac 的克隆目录中执行以下命令。wheel 必须与 Sony 的 Python 版本及架构一致。包里只保留版本及本轮哈希。下载目录应为全新目录。

```bash
wheels=$(mktemp -d)
python3 -m pip download --only-binary=:all: --platform manylinux2014_x86_64 --python-version 3.12 --abi cp312 --implementation cp -r requirements-probe.txt -d "$wheels"
M2_WHEELS="$wheels" bash scripts/local_continue.sh
```

在 Sony 输出的新目录内运行独立短测。仅在已核准的现有联网环境使用，SSH 环境与桌面可能不同。脚本不会自动选择或切换代理。遇到拒绝停止对应来源。Sony 短测配置明确禁用已被拒绝的 Binance，最多 48 个 condition，生产模板参数仍需审核。脚本只停止自己创建的测试子进程。每次新建 diagnostics/check.*，第一行显示路径。初次参考检查后，拒绝的接口不再次探测。

```bash
export PYTHONPATH=src TMPDIR="$PWD/local-data/tmp"
M2_SKIP_REFERENCE=1 M2_SECONDS=60 timeout -k 10 600 nice -n 10 bash scripts/sony_short.sh
```

运行中用 Ctrl-C 请求停止。意外中断时先核对本轮 PID 与工作目录，向本轮 L0 发送 SIGTERM，等 stopped 与提交量稳定，待 L1 追平后再停止其 PID。禁止按名称批量终止。隔离测试主动结束 L1，重启从校验过的检查点追赶。缺少快照、断连、丢帧或无可验证连续性时保持失效。隔离断言失败必须保留日志，此时 run.json 可能为空。停写后另做离线复查，不能把离线补齐当作在线追平。

以下命令在 Sony 私有目录中执行。将 CHECK 设为本次实际路径。仅在离线输出还没有生成时运行 review.py。导出要求新的目标目录。它用 SQLite backup 读取已提交 WAL，逐表含 rowid 校验后只在副本切换日志模式。保留原始段、在线时序和回放报告，派生库可重建。

```bash
source .venv/bin/activate
export PYTHONPATH=src
test -n "$CHECK" && test -f "$CHECK/run/l0.json" || exit 1
test -d "$CHECK/offline" || python scripts/review.py "$CHECK/run" "$CHECK/offline"
python scripts/export_stopped.py "$CHECK" "$CHECK/export"
```

### 离线审核

先校验 ZIP 的外部摘要，在解包目录之外克隆和创建虚拟环境，避免在证据树里产生额外文件。要求临时盘满足 L1 磁盘保留线。下例从解包根目录执行。

```bash
pkg="$PWD"
work=$(mktemp -d)
git clone "$pkg/source-history.bundle" "$work/m2"
cd "$work/m2"
test "$(git rev-parse HEAD)" = "$(cat "$pkg/GIT_COMMIT.txt")" || exit 1
bash scripts/bootstrap.sh
export PYTHONPATH=src TMPDIR="$PWD/local-data/tmp"
.venv/bin/python scripts/verify_delivery.py "$pkg"
```

verify_delivery.py 校验文件清单，在副本核查 previous/evidence/short，逐组重放 previous/evidence 下三组云端样本和 evidence 下三组 Sony 样本，对照原始哈希、记录、质量、检查点及 Sony 在线时序。运行耗时、RSS 和墙钟相关观测另计。即使复查一致，也没有批准收益计算或正式采集。

## 服务模板，仅供批准部署后使用

三份 services/m2-*.service 模板针对用户级 systemd。模板使用 %h/m2-review 占位，需在模板副本中统一替换为实际新目录。保持三份路径一致，预先建好空的 data/session 并创建空文件 data/session/.m2-only，或者先单独让 L0 初始化全新目录。不要给任意已有数据目录补这个标记。先运行 systemd-analyze --user verify，确认服务环境继承的授权网络设置与命令行一致。模板无 Install 段，不会开机自启。已在 Sony 独立目录用实际路径校验模板，未安装或启用。当前授权只使用短测脚本。

- 批准部署后先启动 m2-l0，再启动 m2-l1 与 m2-monitor。L1 没有对 L0 的服务依赖。每个服务独立 Restart=on-failure，五分钟最多四次启动。命令行前台进程用 SIGTERM 或 Ctrl-C。
- 观察 data/session 下的 l0.json、derived/l1.json、derived/quality.json 和 health.json。独立看守程序每十秒检查一次，心跳超十五秒、队列逼近上限、磁盘和服务失败写入日志与 journal。用 systemctl --user status 和 journalctl --user -u m2-l0.service 查询。日志文件每个 4 MiB、五个备份。未配置对外发送告警。
- 正常停止先停 monitor，再执行 systemctl --user stop m2-l0。等 l0.json 显示 stopped，核对同一 session 的 committed 与 derived/l1.json 的 seq，追平后再执行 systemctl --user stop m2-l1。保留原始根、Manifest 和派生库。不使用按名称批量杀进程。
- 只重启 L1 时用 systemctl --user restart m2-l1，核查最后检查点及原始 SHA。只重启 L0 会开始全新会话，重建连接、订阅和盘口，禁止跨会话拼接收益。对持续失败先查磁盘、队列、网络、时钟与权限，禁止循环重试被拒绝的接口。
- 异常断电后，先冻结该 M2 目录做副本，在副本运行 `python -m m2.cli audit PATH/raw --verify` 和 `python -m m2.cli recover PATH/raw --full-scrub`，再审计。recover 改动指定副本的 Manifest。PREPARED 用原始摘要核验完成提交，未知段留在原位置隔离。不可用事后哈希补造录制证明。中断会话的尾部未知。L1 损坏时保留原派生库，改用新目录从头回放。
- 回滚时停完三个 M2 单元，保留新数据与日志。用 bundle 克隆另一目录并在其中 checkout --detach f5f2daa817c37c4c8fb9aee81f80f89a72a657a4，另建虚拟环境和数据根。旧脚本默认 HOME 且未隔离临时盘，不得在本机直接跑旧接续脚本或继续写入现有会话。核对历史格式兼容性后仅离线读取。没有删除、覆盖 M1 或调整现有生产服务的步骤。
