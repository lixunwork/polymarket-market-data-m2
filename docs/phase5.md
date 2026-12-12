# M2 第五阶段复核说明

基线 5e40c9a5730bd81dfb61556afd9e96991b66890b。工程只使用公开、只读行情。没有正式试录许可。外层 baseline.zip 为第四阶段原包，内嵌的 baseline.zip 为第三阶段原包，旧结论和失败记录未改动。新格式使用独立派生目录，禁止在旧 L1 上就地迁移。

## 证据边界

[Polymarket 实时接口](https://docs.polymarket.com/market-data/realtime-data)描述了初始快照、增量、可选时间戳与哈希，以及同一连接上添加或移除 outcome。新增订阅可收到 book。公开 market 规范未给出有保证的逐事件连续序号、前驱哈希或覆盖漏报区间的可信重放。book 的 version、哈希和毫秒时间均不能单独用作连续序号。同一时间可出现多个状态，丢掉一段相互撤销的变更仍可能在下一快照得到相同全档。双路、REST 和镜像校验能发现矛盾，无法排除共同遗漏。

- A 只针对已证明的来源和可见深度。Polymarket 继续关闭严格准入。Binance 需按官方规则桥接、连续更新、同更新号独立已知深度校验，且双边非空。A 不证明交易所范围外的订单、其他来源、结算或收益。没有真实 Binance A 级实证。
- B 用于探索。Polymarket 以已订阅、身份与当前市场一致的官方 WS 全档作为本地起点。检查时间、十进制价量、非空双侧、不交叉、哈希格式和适用的双 Token 镜像。哈希字段存在不等于已复算 WS 状态。每次增量必须在同一候选内有本地前态，并通过同帧附带的最优价核对。无版本独立报价不授予等级。等身份、哈希、时间的 REST 全档冲突切断区间，未对齐的 REST 不用于授信。Binance 桥接后、独立验证前的可见深度最多 B。
- C 包括缺少当前快照、已过期、单侧或空盘、不合规哈希、时间倒退、镜像不符、锁盘和报价冲突等。无法唯一分离一个批次中同 Token 的多次更新亦降为 C。出错后须等新全档，未通过的增量不能自愈。无消息的空档不制造虚构事件。仅在相应控制记录、覆盖报告中标注缺失。
- 每条记录保留 session、boot、source、conn、token 和单调时间。缺口、退订、成员退出、参数改变、全档冲突、进程重启引起的会话变化都不能用相邻区间拼接。L1 自身重启可从 L0 连续追赶，前提是同一会话记录完整且段摘要通过。m2.trust.window 默认只接受 A，显式 explore=True 才允许单独一段 B。每一条腿都必须覆盖整个窗口，不能用多个段补齐。区间从首个合格事件到最后一个合格事件，不外推到下一条控制消息。B 不写入严格 intervals 表。没有任何等级直接授权实盘。
- reports 下按轮次分开记录。quality.json 按 book、price_change 事件计，C 类原因以 reject. 为前缀。一个事件可触及两个 Token。tokens.csv 与 intervals.csv 的 events 按涉及的 Token 计，不能相加与原分母比较。Token 和 condition 必须按文本读取。没有快照时没有可用区间。独立报价、成交、心跳与控制帧保留在原始段，不当作盘口更新事件。

## 轮换与订阅

专用核心分片先加入新增成员，通过同一 WS 写出 subscribe，等待匹配会话的 L1 快照证据。L1 提示只作订阅调度参考。最久等待 18 秒，超时留痕告警后移除到期 ID，保持 L0 正常收包与写盘。不存在独立核心分片或超出临时容量时记录 rotation_gap 并保守重订。不主动切换未获授权的网络。市场池 A/B/C/D 是原有选择分组，和质量 A/B/C 分开。

controls.json 包含入退池、每次计划、未完成发现和断线，subscriptions.csv 逐请求列出首快照，retirements.csv 给出退订写出后关联事件数及断线序号。没有服务端明确回执的退订均标记 UNPROVEN。rotation.json 记录新机制的成员变化与边界缺口。旧机制的切换历史见原包，不追溯补确认。depth.csv 包含全档请求、响应和 WS 对应序号。rest.csv 包含请求失败与耗时。

## 多源与运维

[现货序列规则](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md#how-to-manage-a-local-order-book-correctly)和[永续序列规则](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/websocket-market-streams/How-to-manage-a-local-order-book-correctly)分别处理。现货检查 U 到 u 覆盖下一号，永续检查首条覆盖快照号并核对后续 pu。差量为绝对尺寸。过期、断线、缓冲超限和缺口均不能继承上次授信。BTCUSDT 和 ETHUSDT 分账，现货 trade、永续 aggTrade、报价和深度各留原始事件。预检失败不得将缺失的真实 WS、快照、事件时间或延迟当作零延迟或成功。受限时生产配置关闭 Binance，待授权环境确实可达再独立验证。

L0、L1 与监控均为独立进程。services 为未安装模板，需在授权的专用数据卷另行配置实际路径。自动重启策略为 on-failure，有重启次数保护。L1 用 v3 检查点，校验已提交段与游标，不兼容旧版则从原始 L0 在空目录重建。--compact 仅保存段索引、每日计数、分级区间、检查点和压缩历史。market 元数据由 asof(..., raw=原始目录) 回查并校验，逐帧长表可通过不带 --compact 的同一处理程序在新目录重建。在线空 frames 导出只含表头，并非丢失 L0 记录。daily.json 使用 UTC 日期，按已提交段合并，每分钟刷新，标注部分日期，不伪称全日。监视器检查心跳、滞后、队列、空间、快照和质量，日志按 4 MiB 轮转并保留 5 个备份。告警仅在本地。安全停止先停止 L0，核实队列清空，L1 追至末段后再停止 L1 和监控。未验证数周运行、外部告警送达、真实掉电与长时间 WAL 增长。

## 离线复算

在包根目录执行。Git 克隆和临时派生库应位于受检目录之外。推荐 Python 3.12 以上、websockets 16.0 和 libzstd 1.5.7。不同 zstd 版本可能使 markets.csv 压缩字节数不同，必须单独检查差异。以下命令不打开采集连接。

```bash
set -eu
export LC_ALL=C
root="$PWD"
shasum -a 256 -c SHA256SUMS >/dev/null
dir=$(mktemp -d)
git clone source-history.bundle "$dir/checkout"
cd "$dir/checkout"
test "$(git rev-parse HEAD)" = "$(cat "$root/GIT_COMMIT.txt")"
export PYTHONPATH=src
python3 scripts/verify_phase5.py "$root"
```

只复核新增回归可用 python3 -m unittest discover -s tests -p test_phase5.py -v。合成测试仅在临时目录操作自己启动的子进程。可选 Parquet 对照使用独立离线 pyarrow 26.0.1，执行 scripts/parquet_probe.py 时传入原包第二或第三轮 online-frames.csv.gz 和一个新文件路径。生产运行不依赖 pyarrow。
