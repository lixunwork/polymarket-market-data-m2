# 第四阶段工程审核说明

上次审核提交为 8b33d545cb319253b9900a79de594df05e7810fa。完整旧包保存在 baseline.zip，其中包含第一至第三轮原始证据与更早的开发记录。本轮只使用隔离目录、公开数据和限时进程，未获正式试录批准。未启用 systemd 单元。脚本中的长时运行、部署范例和旧结论不代表授权。

## 独立复算

在解包目录之外克隆。Linux Python 3.12 或更新版本、Git、libzstd 和 requirements-probe.txt 中列出的依赖即可。已有依赖时可跳过 bootstrap 并用现有解释器执行测试。逐市场字节数从 Mac libzstd 1.5.7 生成，其他版本若编码变化，严格逐列对比可能失败，需分别检查解码、原始字节和压缩差异。所有原始副本保留只读，回放在临时目录进行。

```bash
set -eu
export LC_ALL=C
package="$PWD"
shasum -a 256 -c SHA256SUMS > /dev/null
work=$(mktemp -d)
git clone source-history.bundle "$work/review"
cd "$work/review"
test "$(git rev-parse HEAD)" = "$(cat "$package/GIT_COMMIT.txt")"
bash scripts/bootstrap.sh
PYTHONPATH=src .venv/bin/python scripts/verify_phase4.py "$package"
```

验证器核对当前文件集合、旧包固定摘要和旧清单。逐轮检查本地段、会话和记录数，复算订阅、候选区间、失败帧、全档、盘口事件和压缩表。新增轮次另核对在线逐条时间账、停机窗口、离线重建和检查点恢复。复算通过允许出现明确的失败结果。资源用量和重新执行耗时不作为确定性字段。L1 状态格式已升级为 v2，拒绝加载 v1 检查点。历史 L0 保持原样，在新的空 derived 目录从头重建，不要覆盖旧 L1。

## 连续性及替代验证

[Polymarket 实时接口](https://docs.polymarket.com/market-data/realtime-data) 描述初始快照、增量、时间戳、哈希和订退订。公开 market 规范及本次原始字段中未发现有保证的连续序号、前驱哈希或可验证的重放游标。每轮 summary.json 中 schema 和 book_versions 可核。记录序号与帧序号从本地接收开始，同毫秒内可有多个状态，version 为 v2 或缺省时也不能用作逐事件游标。

[Python SDK](https://raw.githubusercontent.com/Polymarket/py-clob-client-v2/main/py_clob_client_v2/utilities.py) 按固定字段串行化。[TypeScript SDK](https://raw.githubusercontent.com/Polymarket/clob-client-v2/main/src/utilities.ts) 对清空 hash 的对象做 JSON 串行化。本次分别实现固定字段与保留原始键顺序及可选 version 的 SHA-1 复算。REST 负载自身能复算只说明内容一致。WS 哈希按接收值比对，缺少 REST 元数据时不声称能独立复算每条 WS 哈希。

严格备选方案需要来源出具覆盖每次变更的有序可验证承诺，例如签名的连续批次、每个批次内全部增量及与可信锚点相连的前驱证明。验证两端身份及所有档位，再逐条校验批次链接和重放结果。任何断链、切换、缺失证明均需重建，恢复后的第一份独立完整校验之前不能计入。两个独立连接或定时 REST 可发现分歧，但都可能漏掉同一段先变更再撤销的更新。即便两端全档相同，仍存在遗漏中间事件的可能。现有接口无法给出上述证明，Polymarket 的 admission 持续关闭。

订阅尝试按连接与 Token 登记。首份经解析的该连接 book 提供到达证据，双边镜像和有效性另行考核。WS book 以全档替换本地候选，price_change 是绝对量，零量删除，按帧原子应用。失效后拒绝无当前快照的增量。重连、切换、离开、参数变化和断流会清空相关候选，恢复从新基准开始。正常的同连接全档刷新不延长任何 VALID。REST 不覆盖 WS，不回填事件。候选编号使用会话、连接、起始记录和 Token。严格窗口要求每条腿各自由单一同会话、同启动、同连接区间完整覆盖，不合并相邻区间。故障测试包括跨重启、迟到的旧 REST、缺少研究腿、非最优档不同、恢复前增量及连接切换。

## 独立全档及逐 Token 文件

results 下每轮独立存放。全长 Token 和 condition 均为文本，请避免用表格软件直接转为数值。

- tokens.csv 包括全部入选 Token、未尝试订阅者和额外 REST 探查对象。valid_intervals 与 valid_ns 为严格统计。visits.csv 按连接列出尝试、首次快照、事件和拒绝数。一条双 Token 事件计入两个 Token，不能把此列直接加总为事件分母。
- candidates.csv 记录本地候选的起止序号、单调时钟、连接及原因，起点包含，终点剔除。summary.json 的 valid 和 event_reasons 是严格区间及互斥事件归因。failures.csv.gz 给出帧与受影响 Token，quote_mismatch.csv 给出实算和报送最优价。
- rest_attempts.csv 包含传输失败。requests.csv 逐响应给出请求、响应、元数据序号、身份、毫秒、哈希、标准化全档摘要和比较结果。先按同 Token、condition、时间戳和哈希对齐，再比较十进制双侧全部价量。at_response 为响应处理时的比较。historical_ws_seq 为离线查到的同一请求窗口的精确版本，含请求开始时已有的候选。候选在请求开始时必须存在，至响应元数据到达时连接和候选编号必须连续，期间同标识全档冲突也会作废。只供单点诊断，不进入在线决策或收益计算。
- plans.json 保留计划与拒绝，controls.json 保留逐时计划、入退组、连接、订退订、时钟和失败。每个退出都记录原因。订阅和退订的 sent 仅表示本端写出。无服务器退订 ACK 证据。markets.csv 是逐市场的 WS 负载归因，报告另列未确认和混合帧。

## 来源、轮换和安全停止

[Binance 现货序列规则](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md#how-to-manage-a-local-order-book-correctly) 和 [USD-M 永续序列规则](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/websocket-market-streams/How-to-manage-a-local-order-book-correctly) 分别处理。先缓存增量，核实快照来自本连接期间且请求晚于最近一次缺口。现货跳过过期更新，检查 U 到 u 覆盖下一更新号，永续首条覆盖快照号并核对后续 pu。另需同更新号完整已知档位比对。断线或缺口废弃旧状态。保留 E、T、接收 UTC、单调时钟和启动标识，缺失上游时间不以接收时间替代。现货 5000 档、永续 1000 档均有限。合成测试不能证明真实接入，正式开关保持关闭。

sony-phase4.json 单轮上限 48 个 condition，每分片最多 200 个 Token，最多 4 条连接。BTC、ETH 的 5 与 15 分钟当前和下一窗口优先，关联事件按整组入选，控制样本上限从 4 降至 2。分页上限不代表全站穷举。已入选的每轮分母独立保留。探查优先分配给已选市场，有候选时每四次给一次候选。核心组完整时先开始，跨期时可保留完整外侧分片和其原观察时间，缺页和缺组留痕告警。若核心组不全，保留旧计划并报告到期，不能认定覆盖。

L0 独立写入，L1 仅读原始段并写独立派生库。过期或损坏的 L1 提示不能阻塞写入。监视器记录本地告警，未配置对外通知。短测由 isolation.py 约束在 120 秒以内的目标窗口，收尾另计。停机时停止请求、尝试退订、关闭连接、记录退出并排空队列，核对 L1 追平、清单和进程。详见 operations.md。没有运行全天压测、长期 WAL 维护或真实掉电试验，不能据此批准长期服务。

从 Git 克隆目录执行以下命令可单独生成报告数据表。脚本将验证原始段之外的各项汇总分母，完整复算仍使用 verify_phase4.py。

```bash
PYTHONPATH=src .venv/bin/python scripts/phase4_tables.py "$package" "$work"
```
