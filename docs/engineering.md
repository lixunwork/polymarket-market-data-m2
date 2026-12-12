# 工程口径和边界

## 录制、重放和恢复

L0 使用原有 Recorder、Store 与 SQLite WAL Manifest。原始应用层 WS 帧与 HTTP 响应保持原字节。生产模板仅允许显式 zstd1 或 zstd3，选定 zstd1。应用层单消息默认 8 MiB，硬记录上限 16 MiB，队列 4,096 条且最多 64 MiB 载荷，目标批次 1 秒或 2,000 条。进程内存还包括 TLS、解码、索引和压缩缓冲。队列满或超长立即报警停录，不隐藏缺口。未进入进程的帧数不可知。

先写 .part 并同步文件和目录，再 PREPARED、原子改名、同步目录、COMMITTED。已索引文件的 SHA256 和逐条载荷摘要由写入端产生。L1 只从只读 Manifest 读取已提交段，核验后再消费。离线 audit --verify 仍需在停写状态全量执行。单段验证和本地序号不构成交易所完整性证明。

L1 独立进程以 SQLite 事务写入 frames、history、intervals、done 和 restart。在线每十段保存一次有限类型、带摘要的 Zstd 检查点，包括未完成 REST 拼接、订阅、盘口、候选状态和统计。重启验证来源，重做检查点之后的段，按 session 和 seq 幂等落库。损坏或不兼容时停止，使用新目录重放。检查点超过 64 MiB 会告警并保留旧检查点。启动核对历史索引仍随段数增长。没有做 14 天规模恢复计时或整机断电测试。

## 市场与网络

- Gamma 使用 keyset、v1/v2 双版本、after_cursor。每轮扫描按 24 小时成交额排序的有限页，保留游标与截断事实。另按当前本地 UTC 桶生成 BTC、ETH 的 5 分钟及 15 分钟当前和下一期 slug，在 Gamma 验证存在性、期限和 Token。下一期发现依赖本地时钟与上游挂牌。
- A 优先当前和下一期。B 对已发现的 BTC、ETH 事件取活跃子市场整组，任一缺失或超限拒绝该组。跨不同事件的价格阈值和期限可一起采集，事件归属只证明采集分组。未实现跨全部合约条款的自动等价证明。C 按观察到的中间价变化、价差、顶层名义金额和更新频率筛选。重复抽样只有变化下界，成交价变化不代表成交笔数。D 取高成交及流动性的政治或体育对照。未达到条件不填满。上限 300 个 condition，生产模板每连接最多 200 Token，最多 4 个连接，实际容量未知。
- 不变分片继续运行。改变的分片先发 unsubscribe，结束旧连接，再按固定 Token 订阅新连接。只有成功应用初始 book 才计入订阅生效。发送退订帧和连接关闭是本地可观测证据，未证明独立服务器 ACK。L1 在缺快照、盘口污染或校验不符时发出本地重同步提示，L0 检查会话与时效，限频重开相关分片。缺少 L1 时继续录制。连接失败退避，认证、策略和限流拒绝不自动绕路。
- Binance 现货 trade、bookTicker、depth 与 USD-M public 的 bookTicker、depth 以及 market 的 aggTrade 分开。合约成交为官方聚合流。REST 先做 time 预检，失败不会请求受限行情。定期 REST 深度分别 5,000 与 1,000 档。先缓冲增量，现货快照不早于首个 U，丢弃 u 不大于快照的更新，要求 U ≤ last+1 ≤ u。永续首条覆盖快照，后续 pu 等于前一 u。断线、错序和档位异常停止准入，等待重新桥接。只覆盖公开可见深度，RPI 等不在证明范围。
- 参考源仅做文档和可达性检查。PolyBolt 需 CLOB 身份和明确 provider，Chainlink 需独立 API key。直接 Data Streams 另需签名。记录规则原文和 resolutionSource，未取得授权前保持 BLOCKED。

## 准入、去重与时钟

Polymarket 从 membership 固定条件、Token、结果，使用 Decimal、绝对量、零删除。对整帧暂存，失败撤销整帧，并使受影响 Token 失效。定位不清时隔离当前连接。镜像仅在同一条件、同连接、二元互补结果的两侧档位数量完全一致时输出一份规范盘口。不同步不能合并。全档以 REST 请求、完整响应及状态拼接，Token、条件、hash 和交易所毫秒完全相同才逐档比较。不同步的 REST 绝不覆盖 WS。

独立 best_bid_ask 没有深度版本。同毫秒内有多个事件，不能确定它指向哪个中间状态。单列同毫秒诊断，不计作正确报价。增量内附最优报价按帧末每个 Token 的最后一对报价逐一比较，任一差异整帧失败。空一侧的 0 或 1 标记不作真实报价。总机会数仍保留独立消息、未对齐和失败项。严格事件分母为 book 与 price_change 事件，时间分母为已计划 condition 的单调时长之和。重点联合时间按有 A/B 计划或缺失核心腿的整个窗口计算，未按活跃程度删减。未订阅的全市场覆盖范围未知。

严格区间以 session、boot、source、connection、Token 或 symbol 分开。Binance 需要序号桥接和另一次同更新 ID 的独立深度比对，VALID 只对已知公开深度成立。Polymarket 缺少可验证的原生前驱序号，单点全档一致仍为 SYNCING。require_window 对每一条指定腿要求同一连续区间完整覆盖收益起止点。禁止合并相邻区间、跨会话、跨机器单调时钟或使用未验证的腿。未启用任何收益计算或交易。

frames 保存本地接收 UTC 及单调时间、出队时间、段 fsync 完成时间、L1 应用时间、事件时间列表及可获得的时钟偏移。源交易时间和成交费率另保存在原始数据与 history。参数在具备响应状态后按记录顺序可见，observed_ns 是实际接收时间。asof 只读同会话不晚于查询序号的观察，跨会话无值时保持未知。未知生效日不回填。排队、出队至 fsync、处理耗时分别统计。接收减事件时间含源端处理和时钟误差，不能识别纯单向网络耗时。没有 NTP 估计时不做校正。

## 官方资料

- https://docs.polymarket.com/market-data/realtime-data.md
- https://docs.polymarket.com/market-data/discover-markets.md
- https://docs.polymarket.com/migrate/rtds-to-polybolt.md
- https://docs.chain.link/data-streams/reference/data-streams-api/authentication
- https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md
- https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/ws-streams/public
- https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/ws-streams/market

## Sony 工程补充

- systemd-timesyncd 提供的是最近一次轮询样本。记录 last_poll.reported_offset_ns、抖动和轮询间隔，不能将旧轮询当作每帧实时修正。实时偏移仍可为 null。
- 短测按会话与连接分别确认 Token，重连计入新分母。独立报价、无法定位版本的 REST 和失效期间的增量单独留在分母中。订阅请求和发送退订都不能当作服务器确认。
- 故障窗口以杀死本次 L1 子进程并确认退出后到重新启动前的单调时间为准。第三轮只计已接收并完成段 fsync 且新提交序号落在窗口的 WS 帧。该计数不能证明断线期间上游完整。第二轮只有提交序号边界，WS 增长为零。第一轮检查点超时，只有离线复核完整。
- 文件 online-frames.csv.gz 保留在线实际可用记录。recv_ns、fsync_ns、applied_ns 是本机 UTC，recv_mono、dequeued、fsync_mono、applied_mono 属于同一 boot 的单调时钟。exchange_ms 可以为空或为多项。L1 追赶时的时延不能替代正常窗口。Zstd 测试为同一 WS 帧序列的离线突发重写，CPU 或队列受并发诊断影响。
