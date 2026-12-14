# rx8 (smartlite) 实现说明

分支 `rx8-smartlite`（基于 `rx` 8b62fa61 = rx7）。依据：`docs/rx8-fallback-design.md` v3（§12 优先，§10 不变）与两份 Codex 评审。未推送、未打 tag、未动 `rx-ci`、未部署。

## 1. 提交

| 提交 | 内容 |
|---|---|
| 6a42daea | 设计文档与两份评审（原样复制） |
| 7fb8ab1b | 底层接口：上下文标记、哨兵错误、reload 退役、tracker 刷新 |
| 827240d1 | url-test 一侧：rxCandidates、线索、通用等待登记 |
| f1f349c6 | 外层协调器与降级状态机 |
| 219c7ae0 | 测试发现的问题修正（见 §4） |
| 3833c5aa | 测试 |
| 49657fda | 日志前缀 `[rx]` → `[SmartLite]` |
| 85e90bdc | 内层 url-test 的拨号失败每连接只报一次（-race 发现） |
| 42d472a9 | 实现说明 |
| 3d527758 | 评审修正：已接收的客户端字节必达路由；包装连接的赢家清掉计划截止（见 §9） |
| 32480716 | 评审修正：策略成员（REJECT 等）对接力是终止性的 |
| c99eac24 | 评审修正：重放与回复的分帧更严格 |
| dafd5ffd | 评审的回归测试（rx_relay_review_test.go） |
| （本次） | 本说明更新 |

## 2. 按文件说明

**constant/rx_relay.go**（新）
- `WithRXProbe` / `RXProbeFrom`：测速标记。带标记的流量不接力、不按目标回避、不作证据。
- `WithRXCoordinated` / `RXCoordinatedFrom`：外层计划中的一次尝试；下面的组只拨自己的选择一次，不再包一层 failover。
- `ErrRXPlanExhausted`：计划用尽，tunnel 不重试（一连接一计划）。
- `RXRetirer`：reload 退役接口。

**adapter/rx_recheck.go**
- 所有 `Proxy.URLTest` 入口（provider 健康检查、组测速、API 测速、recheck）都经 `rxTrace` 打上测速标记；recheck 的 ctx 也保留标记（rx_urltest.go）。
- 新增 `RXColdProbe`：冷测一次，不写历史、不 recheck、不触发 onDialFailed、关 UnifiedDelay、保留错误原因（状态码不符单独报）。

**tunnel/tunnel.go, tunnel/rx_reload.go**
- `shouldStopRetry` 遇 `ErrRXPlanExhausted` 停止重试。
- `UpdateProxies` 换配置后，对被替换或删除的组（按对象身份判断）调用 `RXRetire`。

**tunnel/statistic/tracker.go, rx_tracker.go**
- tracker 在创建时拷贝 Chains/RemoteDst，而接力连接要在之后才定下路线。所以 tracker 向接力连接登记 `RXOnRoute` 回调，在定路时刷新 Chain/ProviderChain/Metadata.RemoteDst。
- 刷新时持 `rxMu`；`MarshalJSON` 也持同一把锁，编码与上游逐字段一致（有测试比对）。

**adapter/outboundgroup/rx_candidates.go**（新），以及 rx_urltest.go、rx_failover.go、urltest.go 的改动
- `rxCandidates`：url-test 对某个目标的首选与备选，沿用它自己的评分和按目标回避。
- 线索（cue）上报给监听它的外层 fallback，同类 10 s 去重，在锁外回调。线索有三种：
  - recheck 连续两次失败；
  - 级联保护（cascade guard）触发；
  - 完整一轮测速全员失败。
- 等待登记表改为通用的 `rxWaiter`，外层尝试也能被"别处已证明该节点坏"推进。
- `rxFailoverAllowed` 在 coordinated 下返回 false；`rxAvoidAllowed` 拆出，供按目标回避使用。
- `rxCommitLeaf`：回归成功后把叶子提交为内层首选（规则同 recheck 提交，pin 下不做）。

**adapter/outboundgroup/fallback.go, rx_fallback.go**
- 新选项：`failover`、`failover-timeout`、`degrade`、`good-delay`(1000)、`recover-interval`(15)、`recover-checks`(5)、`recover-hold`(120)。
- 都不设时 `f.rx.st == nil`，走上游/rx7 路径，行为不变（有测试）。
- 选择规则：
  - 按配置顺序取第一个可用成员：Good，或 Unknown 且 alive；不在验证中；未对该目标回避。
  - 没有可用的，取上次承载流量的成员；再没有，取第一个。
- pin 是上游语义：`Set`/`ForceSet` 经 `setSelected` 串行化，换 pin 时 gen++，使在途结果作废；pin 存在时 rx 不介入。
- 计划构建：
  - 依次为 m1 的两个叶子、m2… 的首个叶子、再补各成员的备选；同一叶子去重；最多 4 个；UDP 只留支持 UDP 的成员。
  - 只展开 rx url-test 成员，其余成员不透明，整体拨号。
  - 策略成员（`rxIsPolicy`：REJECT、REJECT-DROP、PASS、COMPATIBLE、DNS，按成员本身或经 `rxUnwrapLeaf` 得到的当前选择判断，如 Select 当前选中 REJECT）是终止性的：排在首位时不接力，连接完全走上游路径；排在后面时计划在它之前截断（先截到 4 个再截断）；url-test 的策略叶子也不作为备选拨号。TCP、UDP 相同。
- UDP（`rxListen`）：
  - 顺序接力；每次尝试前恢复调用方的 metadata 原样。
  - 赢家对 metadata 的改动保留，供 NAT 使用。
  - 用尽返回 `ErrRXPlanExhausted`；不归责。

**adapter/outboundgroup/rx_relay.go**（新）：TCP 协调器，每连接一个
- 时间表：
  - a0=0，a1=T0，a2=T0+1 s，a3=T0+2 s；T0 = clamp(2×中位延迟, 1.0, 1.5 s)。
  - 明确失败时立即启动下一个；单一游标 `startLocked`。
  - 截止 D = 首拨 + 5 s，且不晚于调用方的截止；赢家脱离 D。
  - 脱离 D 用 `SetReadDeadline(time.Time{})` 和 `SetWriteDeadline(time.Time{})` 两个 setter，不用 `SetDeadline`：`deadline.Conn` 没有自己的 `SetDeadline`，被提升的内层方法绕过它的读管道，计划的读截止会留在赢家上（评审 bug 2）。调用方的 `SetDeadline` 也拆成两个 setter 转发。
- 首个连上的路由由调用方自己的 goroutine 服务，`DialContext` 此时就返回。
- 客户端首包处理：
  - 完整、可重放的 ClientHello（无 early_data、≤64 KiB）发往每条连上的路由，第一个 ServerHello 获胜。
  - 收到 alert 只推进计划；没有更好的结果时把第一个 alert 交给客户端。
  - 其他首包（非 TLS、early_data、空写、先读后写、空闲时到达 D、超过 64 KiB）直接定为第一个连上的路由。
  - 定路时，赢家尚未收到的已接收字节成为 `unsent`：直接定路时是全部暂存字节（含 ClientHello 前缀），竞速赢家是 ClientHello 之后的字节。`unsent` 在写锁 `wmu` 下按顺序只写一次，先于之后的任何写和半关闭；写出之前 `passConn` 返回 nil，sing 的 copy 不能绕过协调器。
  - 半关闭（CloseWrite）：空闲时立即定为第一个路由（不可能再凑齐 ClientHello），先写暂存字节再半关闭；竞速中推迟到赢家确定、其 `unsent` 写完之后；定路后先 flush 再半关闭。
- 定路之前：
  - `NeedHandshake` 为 true，tunnel 在拨号步骤里预写 peek 到的字节。
  - 读等待；ClientHello 之后的写先暂存。
  - 赢家的首批字节按顺序交付且只交付一次，之后 sing 的 copy 才能拆包。
  - 保留 `WriteBuffer` 的 headroom 检查。
- 精确归责（§12.5）：
  - 只有两种算失败证明：明确失败；或独立耗尽自身预算，且在其后启动的另一路径在该预算内有效回复。
  - 同一叶子不能作对照。被取消的尝试和未完成的重放不算。
  - 证据交给谁：同一内层组内的叶子证据交内层 `charge`；跨成员时，某成员的尝试若全被证明失败，则记成员证据（按目标回避 10 min，并在需要时发出线索）。
- 见证者（witness，补齐 §12.5 的"独立耗尽"）：
  - 定路时某个失败方仍在拨号或读首包、且预算未尽，就留到其预算结束（≤T0，≤1.5 s）再下结论。
  - 证据和 "retried via X: ok" 日志等最后一个见证者结束后才发。
  - 客户端关闭连接不影响见证者，它会自行关闭。
- 锁与资源：
  - 锁内不做 I/O。例外是赢家的 SetDeadline/AppendToChains，它们不涉及 I/O，且有顺序要求。
  - 失败方在定路时关闭或取消；已建立的连接只保留赢家这一个尝试。

**adapter/outboundgroup/rx_degrade.go**（新）：状态 Unknown→Good⇄Degraded
- 线索只触发验证，不直接降级。线索来源：
  - 成员证据：60 s 内 ≥2 个可注册域名，或 ≥3 个目标（含 IP 前缀）；
  - 内层线索；
  - 外层自身测速的最新样本失败，或 >2×good-delay。
- 验证：
  - 取快照：url-test 成员测首选与备选两个叶子，其他成员测 1 条路径。冷测，全坏才算坏（2/2 或 1/1）；坏 = 失败、超时、状态码不符或 >2×good-delay。
  - 对照：先测刚救回连接的成员，再按顺序逐个测后序成员，直到有一个达标。没有达标的对照，或快照、代次已变化，则状态不变。
  - 验证进行中该成员算 suspect，新连接从下一个成员起步。
  - 验证未成立后 60 s 内不再验证同一成员。
- 降级时：
  - 等待中的连接立即推进到下一个尝试；
  - 计算 hold：120/300/600 s，降级距上次回归 ≤10 min 时升级，距上次回归 ≥30 min 时清零；
  - 记日志。
- 回归：
  - 每 recover-interval 一轮；前位成员优先；全组探测最多 2 个并发，按成员顺序获取名额。
  - 测内层当前首选叶子，叶子变化则重新计数。
  - 回归条件：过 hold，且连续 recover-checks 轮 ≤good-delay，且期间无新线索（线索清零计数）。
  - 回归后把该叶子提交给内层。排在当前成员之后的成员回归，只恢复其接力资格。
- 调度器：
  - 只在有 Degraded 成员时存在；属于配置代次，RXRetire 时停止。
  - pin 存在时暂停。
  - provider 换掉成员后，残留状态被清理，调度器随之停止。

**adapter/outboundgroup/rx_tls.go**（新）
- `rxClassifyHello`：按记录长度判断 ClientHello，支持多记录拼装，返回精确长度（用于按需精确分配缓冲）。只有最后一个记录恰好结束在 ClientHello 消息末尾时才可重放；记录里在 ClientHello 之后还带别的字节时不重放（直接定路）。
- ~~`rxIsServerHello`~~（第二轮评审已删除，见 §10.2）：现由 `rxJudgeReply` 跨记录收齐握手消息，判定完整的 ServerHello / HelloRetryRequest。

## 3. 偏离与取舍（均选较安全的一侧）

1. `failover-timeout` 只能在 1.0–1.5 s 内调小 T0（超出范围时夹紧）。否则 4 个尝试排不进 5 s。
2. 退避从回归时刻起算：
   - 回归后 ≤10 min 内再降级，升一级；≥30 min 清零；
   - 10–30 min 之间降级，保持当前级别（规格未定义）。
   - 级别对应 hold ×1 / ×2.5 / ×5（120/300/600 s）。
3. Unknown→Good 的条件：一次正常测速通过、一次连接获胜，或一次验证被推翻且有叶子通过。
4. alert 推进计划但不构成证据。~~只有 alert 时交付第一个~~ → 第二轮评审改为：全部失败时交付 a0 自己的回复或错误（§10.2）。
5. 直接定路的情形：空的预写、非 TLS、先读后写、空闲中到达 D。直接定路的证据要等赢家吐出首字节才发。
6. ~~计划尾部会排上不合格成员（在合格成员之后）~~ → 第二轮评审改为：有合格成员时计划只含合格成员；全员不合格时才用全部成员兜底（§10.6）。
7. ~~探测要求 204，组里显式设了 expected-status 时以组为准~~ → 第二轮评审改为：验证与回归探测一律要求 204，组的 expected-status 只用于上游测速（§10.7）。
8. "完整一轮全员失败"只在 URLTest.healthCheck 路径（由 onDialFailed 触发）上观测到。provider 的定时轮次由外层测速线索覆盖。
9. 不透明成员按 Unwrap 下钻到叶子来探测。WireGuard 之类绑定的情况无法判为"不可判定"。
10. ClientHello 只到一部分时，logMetadata 可能显示第一条路由的链。tracker 在定路后刷新，但刷新在 commit 之后立即进行、不在锁内，客户端可能早几微秒读到首包（测试用 Eventually）。
11. 按目标回避不支持由探测提前解除。
12. 见证者机制：规格要求"独立耗尽自身预算"才算证据，而计划时间表下（a2 在 T0+1 s 启动）m1 的备选叶子在赢家回复时往往还没耗尽预算。若在定路时直接取消，整组黑洞永远拿不到成员证据（§9.2 无法成立）。所以让它在预算内继续跑完，代价是救回路径上最多多占一个连接和一个 goroutine ≤1.5 s。常用路径不受影响。
13. 每个连接、每个内层 url-test 只调用一次上游 `onDialFailed`，与上游自身每次拨号只报一次的计数一致。外层 fallback 本来就只对 a0 调用一次。（第二轮评审后 GroupBase 自身已无竞争，见 §10.12。）
14. ~~接力路径改用 `rxOnDialSuccess`（TryLock）~~ → 第二轮评审修正 GroupBase 本身后删除，接力路径直接调用 `onDialSuccess`（§10.12）。
15. 日志 `recovered (n rounds, …)` 中，n 是到回归时连续通过的轮数，hold 期间也会累计，所以可能大于 recover-checks；括号里只列最近 recover-checks 个延迟。
16. 策略成员（REJECT、REJECT-DROP、PASS、COMPATIBLE、DNS）终止计划，而不是被当作"失败的尝试"跳过（评审 bug 3）。排在后面的策略成员截断计划：前面的尝试都失败时，连接返回 ErrRXPlanExhausted，而不是去拨策略成员。这与上游一致：上游只拨所选成员一次。
17. ClientHello 记录在消息之后还带字节（规格未覆盖）：不重放，直接定为第一个路由，所有已接收字节原样交付。
18. websocket early-data（`websocketWithEarlyDataConn`）和 TFO（`tfoConn`）在懒拨号完成前，deadline setter 是空操作（TFO 的关闭与晚到连接见 §10.14）。重放写会触发真正的拨号/握手，可能卡住，直到协调器在定路时或 D 时关闭连接。所以这类连接的重放写受 D 约束而不是受预算约束。卡住的写算"未完成的重放"，不作证据（损失精度，不会误判）。
19. 空闲时 CloseWrite 立即定路（见 §2 relay 部分）。规格没有写半关闭。

## 4. 测试发现并修正的问题（219c7ae0、85e90bdc）

- 客户端在赢家回复后立即关闭，会丢掉见证者的证据和日志。由 12-10 回放测试发现：没有一次降级。
- 回归探测原本由多个 goroutine 争抢探测名额，"前位优先"得不到保证。
- provider 替换成员后，残留的 Degraded 状态会让调度器一直空转。
- 分片 ClientHello 的长度提示偏小。
- 同一内层 url-test 被并发 `onDialFailed` 两次（-race 发现）。
- 接力路径 `onDialSuccess` 与并发提交之间的数据竞争（-race 发现，见 §3.14）。

## 5. 内存（路由器 1 GB VM）

- 常用路径（首个尝试按时回复）每连接只有一个短命的拨号 goroutine，与 rx7 的 `rxDialPrimary` 相同。已建立的连接不占额外 goroutine（实测见下表，goroutines/conn 只有本地 server 的 1 个）。
- 计时器只有一个 `time.AfterFunc`，负责下一个时槽或截止。
- 缓冲：
  - ClientHello 缓冲按需分配，大小按记录长度精确计算，64 KiB 为上限，定路即释放；
  - 读回复用池化的 `buf.NewSize(16 KiB)`，只拷贝实际读到的字节。
- 组级 map 均有上限：
  - 回避表沿用 rxMaxTargets 4096 加 TTL 修剪；
  - 成员证据每成员最多 32 条、60 s；
  - 等待登记在尝试结束、定路或关闭时清理（测试断言为 0）。
- 探测每组最多 2 个并发；没有 Degraded 成员时不存在 ticker。

`go test -run '^$' -bench BenchmarkRXCommonPath -benchmem -benchtime 3000x -count 3`（本地 TCP，Ryzen 9 9950X；每次为拨号 + ClientHello + ServerHello + 关闭，本地 server 与 TCP 栈的开销各变体相同）：

| 变体 | allocs/op | B/op |
|---|---|---|
| upstream fallback | 42 | 2.4 KB |
| upstream url-test | 41 | 2.4 KB |
| rx7 url-test failover 包装 | 69 | 5.3 KB |
| rx8 fallback 协调器（普通成员） | 88 | 7.4 KB |
| rx8 fallback 协调器（rx url-test 成员，实际配置） | 96 | 7.8 KB |

ns/op 都在 21–30 µs，偶有调度抖动的离群值，不作比较。

`TestRXRetainedPerConn`（400 个保持打开的已握手连接，GC 后的堆增量）：

| 变体 | 保留 B/conn | goroutines/conn |
|---|---|---|
| upstream fallback | 0.8–1.3 KB | 1.00（server） |
| rx7 url-test failover | 1.8–2.0 KB | 1.00 |
| rx8（普通成员） | 2.7–2.9 KB | 1.00 |
| rx8（url-test 成员） | 2.8–2.9 KB | 1.00 |

即每个打开的连接比 rx7 多约 1 KB；以 2000 个并发连接计约 2 MB。

## 6. 测试

全部带 `-race`。新增测试如下：

- **relay**
  - TestRXFallbackOptions：选项解析、默认值与夹紧。
  - TestRXRelayOffIsUpstream：不设选项或只设 degrade 时不接力。
  - TestRXRelayCommonPath。
  - TestRXRelayNodeOfFirstMemberSilent（§9.1）：组内单节点坏，由内层 charge 归责，外层不动。
  - TestRXRelayFirstMemberSilent（§9.2）：成员证据与按目标回避。
  - TestRXRelayThreeStuckAttempts：前三个尝试分别卡在拨号、重放写、首次读；a3 按时启动并获胜；其余被回收，无泄漏。
  - TestRXRelayDoubleBlackholeRealTiming（§9.3）：真实时间表下 a3 约 3 s 获胜（<5 s），赢家传输超过 5 s。
  - TestRXRelayEarlyDataNotReplayed。
  - TestRXRelayAlert。
  - TestRXRelayDestinationDown（§9.5）：不归责，返回 ErrRXPlanExhausted。
  - TestRXRelayNotReplayable、TestRXRelayFragmentedHello。
  - TestRXRelayWinnerOutlivesDeadline。
  - TestRXRelayHeadroomAndConcurrency（§9.9）：vision 式 headroom，以及并发 close 与 deadline。
  - TestRXRelayProbeIsolation（§9.7）：直接测 Fallback、经 Select 测，都不被救回。
  - TestRXRelayOpaqueMember：Select 成员只拨一次，coordinated 标记到达叶子，内层不再包一层。
  - TestRXRelayTrackerFollowsWinner。
  - TestRXRelayUDPSequential：顺序接力，metadata 原样传递，NAT 地址保留。
- **degrade**
  - TestRXDegradeVerifyTwoOfTwo / OneOfOne / Mixed / SlowIsBad。
  - TestRXDegradeNoPassingControl：含"先测救援成员""其余按顺序""对照过慢"三种情形。
  - TestRXDegradeSuspectDuringVerification（§9.6b）。
  - TestRXDegradeAdvancesWaitingConnections。
  - TestRXDegradePinVoidsVerification。
- **regression**
  - TestRXRegressGoodBadGood（§9.6）。
  - TestRXRegressHoldAndGoodDelay。
  - TestRXRegressBackoff：120/300/600、封顶、10–30 min 保持、30 min 清零。
  - TestRXRegressLeafChangeAndCue。
  - TestRXRegressLaterMemberEligibleAgain。
  - TestRXRegressConcurrency：前位优先，≤2 并发。
  - TestRXRegressPinPauses。
  - TestRXRegressSchedulerLifecycle（§9.8）：回归后、reload、provider 换成员、验证中 reload，四种情形都无 goroutine 泄漏。
- **回放** TestRXOutageReplay20261210（§9.10）
  - 虚拟时钟，每步 5 s；每步一个连接，目标轮换；每 15 s 一轮回归。
  - 结果：301 个连接，0 失败；故障后第一个连接即被救回；10 s 内离开甲骨文；4 次切换：
    - 20:48:10 甲骨文→低倍率
    - 20:51:05 低倍率→优化线路
    - 20:57:00 优化线路→低倍率
    - 21:00:00 低倍率→甲骨文
  - 无回切到仍坏的成员；甲骨文的三次单点通过不导致回归。
- **其他**
  - TestRXClassifyHello（TestRXIsServerHello 在第二轮评审中由 TestRXJudgeReply 取代）。
  - TestRXTrackerRefreshAndJSON（与上游编码逐字段比对，并发快照）、TestRXTrackerPlainConn。
  - TestRXRetireOnReload、TestRXPlanExhaustedStopsRetry（含反例）。
  - BenchmarkRXCommonPath、TestRXRetainedPerConn（测量，`-short` 跳过）。
- **代码评审的回归测试**（rx_relay_review_test.go，见 §9）
  - TestRXRelayKeptBytesReachTheRoute：ClientHello 分两次写、中间到达 D；看似 TLS 实则不是；第二次写里才出现 early_data；超过 64 KiB；ClientHello 之后的字节与后续写按序到达竞速赢家。
  - TestRXRelayWinnerDeadlineCleared：赢家用 `deadline.NewConn` 包装，分首个路由、竞速赢家两种，各用 Read 和 `N.UnwrapReader` 拆包后读，传输跨过 D；另有调用方在定路前设截止、定路后清除的情形。
  - TestRXRelayPolicyMemberIsTerminal：REJECT / REJECT-DROP / PASS 排首位（不接力，后面的成员拨号次数为 0）；REJECT 在中间（计划在它之前截断）；Select 当前选中 REJECT；UDP。
  - TestRXReplayFraming：零长度握手记录后跟 0x02 不算 ServerHello；记录在 ClientHello 之后还带字节时不重放。
  - TestRXRelayHalfClose：空闲时（前缀、然后 EOF）；竞速中（赢家及其字节之后才 EOF）。
  - TestRXRelayLateLoserDialClosed：不理会 ctx 的拨号在定路后才返回，其连接被关闭。

已有测试的含义未改动。

最终运行结果（评审修正后，提交 dafd5ffd 的代码）：

```
$ go build ./... && go vet ./adapter/... ./tunnel/...      # 通过
$ go test -race -count=1 ./adapter/... ./tunnel/... ./constant/...
ok  	github.com/metacubex/mihomo/adapter	1.051s
ok  	github.com/metacubex/mihomo/adapter/inbound	1.012s
ok  	github.com/metacubex/mihomo/adapter/outbound	1.011s
ok  	github.com/metacubex/mihomo/adapter/outboundgroup	46.101s
ok  	github.com/metacubex/mihomo/adapter/provider	1.014s
ok  	github.com/metacubex/mihomo/tunnel	1.008s
ok  	github.com/metacubex/mihomo/tunnel/statistic	1.015s
ok  	github.com/metacubex/mihomo/constant	1.009s
$ go test -race -count=3 ./adapter/outboundgroup/
ok  	github.com/metacubex/mihomo/adapter/outboundgroup	136.109s
```

评审修正的两个中间提交（3d527758、32480716）各自从 git archive 单独构建并 vet 通过。c99eac24 与 dafd5ffd 的差别只是新增的测试文件。

## 7. 日志前缀

按用户决定（2026-12-10），所有 rx 日志（rx7 的 url-test、failover、fallback 各处，以及 rx8 新增的日志）统一为 `[SmartLite] <组名>: ...`。配置键、包名、文件名不变。设计文档中的日志示例已同步。路由器的日志保存器由协调方改为同时匹配两种前缀。

## 8. 已知限制与未验证项

- 只做了单元测试和本地端到端测试，没有在真实节点、真实路由器上跑过。vless/vision、REALITY 等真实协议下的重放行为，只用 headroom 模拟验证过。
- ~~上游 `GroupBase` 的 failedTimes 锁外写~~：第二轮评审已修正（§10.12）。
- tracker 的路线刷新与客户端读到首包之间有微秒级先后（§3.10）。
- 回放测试的时间是压缩的：relay 用测试时间表（T0 150 ms），线索与回归用虚拟时钟。生产时间表下见证者会让成员证据晚到最多 1.5 s。
- 线索之一"完整一轮全员失败"只走 URLTest.healthCheck 路径（§3.8）。
- 工作区说明：本分支位于一个独立 clone 中（`.../agent-ae9ab96ef98b7fe14/mihomo-rx8`），没有推送到任何远端。需要的话从该路径 fetch `rx8-smartlite`。
- ws early-data / TFO 出站在 rx8 下的真实行为（§3.18）只按代码推断，没有测过。

## 9. 代码评审修正（3d527758、32480716、c99eac24，测试 dafd5ffd）

每个问题都先用评审给的复现测试（/tmp/rx8-code-review/rx_audit_test.go）确认失败，修正后改写成套件里的回归测试（§6）。

1. **已接收的 ClientHello 前缀丢失**（严重）
   - 现象：ClientHello 分两次写，第一次写后到达 D，直接定路时只有第二次写的字节到达路由。
   - 修正：每次定路都生成 `unsent`（§2 relay），在 `wmu` 下按序只写一次，写完之前不允许 sing 拆包。
   - 逐一核对的透传路径：D、计划用尽、解析失败（非 TLS）、early_data、超过 64 KiB、armed 时 Close / CloseWrite、竞速赢家的后续字节。
   - Close 时丢弃 `unsent`（客户端已放弃）。
2. **包装连接的赢家留着 5 s 截止**（严重）
   - 原因：`adapter/outbound/base.go` 的 `NewConn` 把所有非 `syscall.Conn`、非 ipstack 的连接包进 `deadline.NewConn`。`deadline.Conn` 没有自己的 `SetDeadline`，提升上来的内层方法绕过读管道，所以 `SetDeadline(time.Time{})` 清不掉计划的读截止，赢家在 D 时读超时。
   - 修正：定路时用 `SetReadDeadline` / `SetWriteDeadline` 清除；调用方的 `SetDeadline` 也拆成两个 setter 转发。
   - 变异检查：撤销定路处的修正，4 个子测试失败；撤销转发，调用方子测试失败。
3. **REJECT 等策略成员被跳过**：见 §2 计划构建和 §3.16。
4. **分帧**：见 §2 rx_tls.go 和 §3.17。

用 `deadline.NewConn` / `N.NewDeadlineConn` 包装的位置（grep 结果）：
- 出站：
  - `adapter/outbound/base.go` 的 `NewConn`：包装所有非裸 TCP 的连接，如 vless（含 REALITY/vision）、vmess、trojan、shadowsocks（含 shadow-tls 等插件）、ssr、snell、带 TLS 的 http/socks5，以及 anytls、hysteria/hysteria2、tuic、mieru、sudoku、singmux 等会话型出站的流。按类型判断推得。
  - 不包装：裸 `*net.TCPConn`（direct、不带 TLS 的 socks5/http）和 ipstack 连接。
  - `transport/vmess/websocket.go`：ws 连接（三处）。
- 入站（与本功能无关）：listener/shadowsocks、listener/sudoku、listener/sing，以及 transport/xhttp、gun、trusttunnel 的服务端。
- 自定义 deadline 实现：`websocketWithEarlyDataConn` 和 `tfoConn`（拨号前 setter 为空操作，见 §3.18）、gun、xhttp、anytls stream。两个 setter 分开调用对它们都正确。

评审要求的额外检查：

- **(a) 半关闭**：
  - 空闲、armed、竞速、定路后四种状态都核对过，规则见 §2 relay。
  - 半关闭总在已接收字节之后。
  - armed 时的 Close 关闭全部尝试，不写 `unsent`。
- **(b) 拨号阶段带握手的出站与截止/取消**：
  - vless（含 REALITY/vision）、vmess、trojan、shadowsocks（含 shadow-tls）、ssr、snell、socks5、http、ssh、sudoku 都用 `SetupContextForConn`（已 grep 确认）。协调器在定路或 D 时取消 ctx，连接被关闭，握手中断。
  - 会话型出站（anytls、mieru、hysteria/2、tuic、singmux、wireguard 等）把 ctx 传给各自的客户端。
  - ws early-data 和 TFO 的握手发生在第一次写，也就是重放写。它们的 deadline 在拨号前是空操作，所以重放写只受 D 约束：协调器在定路或 D 时关闭连接，写随即返回。这类卡住的写不作证据（§3.18）。
  - 不理会 ctx 的 `DialContext` 会保留自己的 goroutine，直到出站自身超时；它返回的连接会被关闭，见 (c)。
- **(c) 赢家确定后的泄漏**：
  - 定路后才返回的失败方拨号：连接被立即关闭（TestRXRelayLateLoserDialClosed）。
  - 见证者：通过 `witnessDone` 关闭连接。
  - 等待登记：在尝试结束、定路或关闭时清理（已有测试断言为 0）。
  - TestRXRelayThreeStuckAttempts 和 TestRXRegressSchedulerLifecycle 检查 goroutine 无泄漏。

## 10. 第二轮代码评审修正（d03c4dbb … 1e4bb07d）

评审：review-code-2.md（协调方给出 14 项，按顺序处理）。每项先写回归测试并确认在修正前失败，然后修正。确认失败的方式有三种：
- 在修正前的代码上直接运行；
- 用 git archive 导出修正前的版本，在副本里运行；
- 变异检查：修正后撤回关键一行，测试随之失败。

新测试在 `adapter/outboundgroup/rx_review2_test.go`、`rx_groupbase_test.go`、`component/dialer/rx_tfo_test.go` 和 `tunnel/rx_reload_test.go`。

### 提交

| 提交 | 项 | 内容 |
|---|---|---|
| d03c4dbb | 1 | 接力连接的写错误终止 tunnel 重试 |
| 796c8ef5 | 2、13 | 完整 ServerHello 才算赢；全部失败时由 a0 应答 |
| f78b559e | 3 | 按目标或拨号时到达的策略节点终止计划 |
| b8d6d353 | 8 | rx url-test 的 pin 归一把锁；选路代次 |
| 72731305 | 4 | 回归连胜绑定路径；内层确认后才发布 Good |
| 3ce029de | 5 | 验证的对照是另一条路径，探测前冻结 |
| ac195de2 | 6 | 计划只含合格成员；登记时看降级状态 |
| f64e01e7 | 7 | 探测不留痕迹；验证要 204 |
| e90d5cc8 | 9 | 退役的 fallback 不再订阅内层 |
| 0c9a9af9 | 10 | 已建立的接力连接释放组和输家 |
| ddf816e9 | 11 | 一个组的验证工作有界 |
| ded5d615 | 12 | GroupBase 计数无竞争，健康检查在锁外 |
| 1e4bb07d | 14 | TFO 拨号中被关闭时关闭晚到的连接 |

### 必修项

1. **部分预写后 tunnel 重试并重发**（严重）
   - 修正：功能开启时，接力连接 `Write` 的错误一律包装成 `rxNoRetryError`。
     - 它 `Unwrap() []error` 返回 `C.ErrRXNoRetry` 和原错误，`Timeout()` 沿用原错误。
     - 返回的计数是实际写出的字节数（`rxWrittenOf`；flush 失败时按 `flushLeft` 计）。
   - `tunnel.shouldStopRetry` 遇到 `C.ErrRXNoRetry` 即停止。
   - 功能关闭时不经过接力包装器，行为与上游相同。
   - 测试：TestRXRelayWriteErrorStopsRetry、TestRXNoRetryStopsRetry（tunnel）。
2. **截断的 ServerHello 赢下竞速**（严重），以及第 13 项
   - 修正：`rxJudgeReply` 跨记录收齐握手字节，结果分三种：收齐、无效、需要更多。
     - 收齐：类型 2（ServerHello，含 HelloRetryRequest），长度在 38 B 到 8 KiB 之间，且能完整解析（扩展向量恰好结束在消息体末尾）。
     - 无效：alert、非握手记录、长度越界、解析失败。
     - 需要更多：还没收齐。
   - `rxReadReply` 在截止内增量读取，直到有结论。
   - 提前关闭或出错、只收到部分回复的路线算失败，部分回复不算证据。见证尝试（输掉竞速后在自身预算内继续跑）拿不到完整回复（含提前关闭）时才构成证据；收到有结论的回复，无论有效还是无效，都撤销证据。
   - 定路时，预读的字节和终止错误按序交付：先交付缓冲（`pending`），再交付一次错误（`readErr`）。
   - ClientHello 一侧同样要求扩展向量恰好耗尽消息体，否则视为格式错误，不重放。
   - 第 13 项：全部尝试失败时，先看有没有到达策略节点的尝试；再看 a0 是否有回复字节，有则按 Fallback 模式定到 a0，交付 a0 自己的回复和错误；否则返回包装了 a0 错误的失败。不再交付后序路线的 alert。
   - 测试：TestRXJudgeReply、TestRXRelayTruncatedServerHello、TestRXRelayReplyWithError、TestRXRelayFirstAttemptAnswersWhenAllFail、TestRXClassifyHelloTrailingBytes。
   - 测试夹具 `rxServerHello` 改为一个合法的 47 字节 ServerHello。
3. **按目标避让选中的 REJECT 被外层跳过**（严重）
   - `expand` 在应用目标避让之后，看实际候选的首个叶子；它是策略节点时计划在此截断。
   - 不透明成员（Select 等）在拨号成功后用 `rxConnIsPolicy` 检查：看连接的 `Chains()[0]` 是否为 REJECT / REJECT-DROP / PASS / COMPATIBLE，或是在成员子树内（深度 ≤4）找到的策略节点。
   - 是策略时该尝试进入 `rxAtPolicy` 状态：截断计划，取消后序尝试；前面没有仍在进行的尝试时立即按 `rxCommitPolicy` 定路。
   - 策略定路不记承载、不发证据，所有已保留的字节都写给它（与 Direct 定路相同）。
   - rx7 内层 failover 的 `rxFailoverAllowed` 也排除策略节点。
   - 测试：TestRXRelayPolicyAtDialTime。REJECT 连接的 `Write` 返回 `io.EOF`，tunnel 按 REJECT 链处理，与上游相同。
4. **回归连胜跨路径拼接，外层先于内层发布**（重要）
   - 连胜绑定 `rxRegKey{叶子, 选路代次, 组代次}`。路径变化（换叶子、换 pin、provider 换节点）时连胜清零，旧计数不续。
   - 最后一轮通过后，先调用 `rxCommitLeaf`，再确认内层的 `rxFirstLeaf()` 正是本轮的叶子，并在锁内复核，才发布 Good。内层拒绝时连胜清零，不发布。
   - hold 与 120/300/600 s 退避不变。
   - 测试：TestRXRegressStreakBoundToPath；TestRXRegressLeafChangeAndCue 按"清零"的新语义调整。
5. **验证的自我对照**（严重）
   - 探测前冻结被测成员的路径和对照列表。
   - 对照只取：排在后面的成员（救援成员优先）、当前合格、叶子不与被测成员的任何路径共享。
   - 出结论时复核：成员仍在、被测路径未变、对照路径未变。任何一项变化都视为"不可判定"，保持原状态。
   - 测试：TestRXDegradeControlIsIndependent（共享叶子不能当自己的对照）。
6. **计划里混入可疑、Degraded 或被避让的成员**（重要）
   - 有合格成员时，计划只含合格成员；全员不合格时才用全部成员兜底（替代 §3.6）。
   - `addWaiting` 在锁内检查成员状态，成员已 Degraded 时返回 false，尝试立即按"已证实为坏"推进，不会错过降级时复制的等待名单。
   - 测试：TestRXPlanEligibleOnly、TestRXRelayLateRegistrationAdvances；TestRXRegressLaterMemberEligibleAgain 的期望改为 [m1, m3]。
7. **带探测标记的拨号改变业务状态**（重要）
   - 带探测标记的拨号：不记最后承载，不做 Unknown→Good，不调用 `onDialFailed` / `onDialSuccess`。Fallback 和 rx url-test 都如此（url-test 只在 rx 开启时改变，关闭时与上游相同）。
   - 验证与回归探测一律要求 204（替代 §3.7）。
   - 测试：TestRXProbeDialsLeaveNoTrace。
8. **ForceSet 与回归提交在 `u.selected` 上的竞争**（重要）
   - rx url-test 的 pin 写入（`ForceSet` → `setPin`）、回归提交和所有读取（含 JSON 的 `fixed` 字段，经 `selectedName()`）都在 `r.mu` 下。
   - pin 改变或 fast 节点改变时，选路代次 `selGen` 加一，候选快照随之失效。
   - rx 关闭时 ForceSet 走上游原路径。
   - 测试：TestRXURLTestPinSynchronised。变异检查：撤回 ForceSet 的修改，-race 报竞争。
9. **退役后重新订阅**（重要）
   - `listenTo` 在已退役或已订阅时直接返回。订阅之后复核：此时已退役或该成员已被移除，就撤回订阅（`rxUnlisten`）。
   - `observe` 在成员变化时取消不再是成员的 url-test 的订阅（在锁外进行）。
   - 测试：TestRXRetiredFallbackDoesNotListen。
10. **长连接保留已关闭的首路和旧配置对象**（重要）
    - 定路后 `cur` 指向赢家。
    - 尝试自带 `s` 引用，连接记录 `name`、`step`，用于日志和时槽。
    - 迟到归责、见证者、Close 全部结束后（`holds` 归零），释放：组引用、chains、已报告列表、计划，以及赢家对组和候选的引用；`attempts` 只留赢家。
    - pass 阶段的 `AppendToChains` 不再写入 `c.chains`。
    - 测试：TestRXRelayReleasesAfterBlame。

### 建议修复项

11. **验证工作有界**
    - 每组最多 2 个验证同时进行（`rxVerifyParallel`），其余排队，退役时清空队列及其 verifying 标记。
    - 对照测量按（叶子、选路代次、组代次）缓存 15 s（`rxControlReuse`），同一轮里多个成员共用。
    - 测试：TestRXVerificationWorkBounded；"不合格"子测试把时钟推进 1 min，避免复用缓存中 m3 的结果。
12. **GroupBase failedTimes / failedTesting 竞争**（上游既有，接力放大）
    - `countFailure`：`onDialFailed` 的计数逻辑原样搬入，在锁内执行。它需要的健康检查在锁释放后才跑，并发的拨号结果不再排在网络调用后面。
    - `healthCheck`：用一次 `CompareAndSwap` 领取，两个调用者不会同时测 provider；`failedTimes` 在锁内清零。
    - `onDialSuccess`：取锁（锁只是短暂持有，不跨健康检查）。
    - 接力的 `rxOnDialSuccess`（TryLock）随之删除。
    - 与上游的差别：健康检查进行中，其他失败照常计数，到阈值时触发的检查因领取失败直接返回；检查完成后计数清零。上游在这期间让这些失败排队等锁，检查结束后再计入。
    - 测试：TestRXGroupBaseCountersRace（-race）、TestRXGroupBaseHealthCheckOutsideLock、TestRXGroupBaseHealthCheckClaimedOnce。三者在修正前都失败。最后一个用自旋屏障让 8 个调用者几乎同时进入，修正前每次都失败（观测到最多 3–7 个并发）。
    - 没有改：`URLTest.healthCheck` 在另一轮检查进行中时仍会调用 `rxAfterHealthCheck`，读到的是上一轮的存活状态。影响仅是可能重复一次线索，可接受。
13. 见第 2 项。
14. **TFO 晚到的连接**
    - `tfoConn` 用一个 mutex 排定 Close 与连接发布的先后。
    - Close 之后才到的连接立即关闭，首次写返回 `io.ErrClosedPipe`。
    - 其他读取都经 `conn()`。行为无其他变化。
    - 测试：TestRXTFOCloseDuringDial（修正前写成功、连接未关）、TestRXTFOCloseRacesPublish（修正前 -race 报竞争）、TestRXTFOWriteWithoutClose（对照）。

### 只记录、不改

- **空预写 `Write(nil)` 提前定路**（§3.5）。
  - 场景：tunnel 先 peek 客户端 200 ms；客户端这段时间没发数据，而出站需要握手时，tunnel 调用 `Write(nil)` 让出站完成握手。接力包装器在定路前总报告需要握手，所以这次空写会把连接定到首路。ClientHello 晚于 200 ms 到达的连接因此没有接力。
  - 不改的原因：
    - 包装器无法区分两种空写：一种是首路真的需要握手（服务器先发言的协议，如 SMTP、SSH，靠这次空写建立远端连接，服务器的问候才能流回）；另一种只是接力包装器自己的需要。
    - 若推迟到客户端数据到达再决定，服务器先发言的连接会卡到超时。
    - 正常客户端在 TCP 建立后几毫秒内就会发出 ClientHello，200 ms 后才发的情况少见。

### 推迟项（不在本轮清单内）

- **pin 代次不约束在途计划**（评审 §4 第三条）：旧计划在 pin 改变后仍可能用原首路定路并记承载。现在的选路代次只用于回归和验证。要彻底处理，需要在启动、定路、发布三处校验同一代次，并为已交付字节的连接设计"保留字节流、禁止过期归责"的规则，改动面大，留待下一轮。
- **重载时显式停止旧 provider 的后台任务**（评审 §3 第二条后半）：第 10 项已释放连接对组的引用，旧 provider 随之可被回收；但没有加显式停止。
- **WireGuard 独立 bind 丢失探测标记**（评审 §4 第四条后半）：后台 context 出发的底层 UDP 拿不到标记，探测结果可能经过另一条路径。没有修改，频率未测。

### 测试结果（1e4bb07d）

```
$ go build ./...                                                    # 通过
$ go vet ./adapter/... ./tunnel/... ./constant/... ./component/dialer/...   # 通过
$ go test -race -count=1 ./adapter/... ./tunnel/... ./constant/... ./component/dialer/...
ok  	github.com/metacubex/mihomo/adapter	1.048s
ok  	github.com/metacubex/mihomo/adapter/inbound	1.011s
ok  	github.com/metacubex/mihomo/adapter/outbound	1.010s
ok  	github.com/metacubex/mihomo/adapter/outboundgroup	47.902s
ok  	github.com/metacubex/mihomo/adapter/provider	1.015s
ok  	github.com/metacubex/mihomo/tunnel	1.008s
ok  	github.com/metacubex/mihomo/tunnel/statistic	1.016s
ok  	github.com/metacubex/mihomo/constant	1.008s
ok  	github.com/metacubex/mihomo/component/dialer	1.211s
$ go test -race -count=3 ./adapter/outboundgroup/
ok  	github.com/metacubex/mihomo/adapter/outboundgroup	141.985s
```

仍未验证：真实节点、真实路由器、真实 TFO 内核路径（TFO 修正只用受控拨号测过）。

## 11. 全局变慢：广泛冷却、证据分级（rx8-widespread：527622d4、e728180c，测试 66dec0ac）

实验室场景 global-slowdown（results/20261210-194614-global-slowdown-rx8 与 -193710-…-rx7）：所有路径同时变慢并抖动 5 分钟，没有真正的故障。rx8 在这一场景里反复验证、反复回避，内层 低倍率 换选 25 次（rx7 为 5 次）。

### 根因：内层换选

日志：356 条 "retried via"；所有被证实的失败都是 "no reply in N ms"，N 在 1.4–4 s；甲骨文 的按目标回避累积到 32 个目标；低倍率-1 与 低倍率-3 交替出现 "failed for N targets: avoiding it for the group"。

1. **按预算定罪。** 输家的证据门槛是它自己的预算（T0 = clamp(2×中位数, 1.0, 1.5 s)，同一计划里只差 1 s 的步进），赢家一给出回复，输家只要"在预算内没回复"就被定罪。全局变慢时预算内没回复的只是慢，不是坏：晚一点它也会回复。rx7 的内层 failover 门槛是 T = clamp(2×中位数, 1.5 s, failover-timeout 3 s)，抖动的节点中位数高，T 接近 3 s，误判少得多。
2. **外层回避把目标推给 低倍率。** 甲骨文 每被定罪一次就对该目标回避 10 分钟，这些目标的新连接都从 低倍率 开始。
3. **低倍率 的两个节点互相定罪。** 在 低倍率 里，a0（低倍率-1）预算到期后 a1（低倍率-3）先回复，低倍率-1 被 charge；下一次反过来。按目标 2 域名/3 目标升级成组级（suspect + 1000 的 realFail 罚分），url-test 换选。这是 rx8 的接力证据造成的，不是 rx7 url-test 自身的行为。

另有一处日志缺陷（527622d4）：全部尝试失败、由 a0 应答时，日志行在定路之后读 a0，其候选已被释放，打印出 "%!s(PANIC=String method: … nil pointer dereference)"。现在在定路前取下 a0 的记录。测试：TestRXRelayFailedPlanLogLine（在修正前的代码上失败，输出与实验室日志相同）。

### 修改

1. **证据分两级（rx_relay.go）。**
   - 线索（cue）：输家在预算内没回复（赢家公平地在其预算内回复，不同节点）。时间与以前相同，在预算到期时发出，只触发组的验证（`memberCue`：60 s 内 2 域名或 3 目标）。
   - 证据（proof）：输家确实失败（出错），或一直沉默到计划截止 D（首次拨号 + 5 s）。只有证据才 charge 内层节点、对外层成员做按目标回避（`memberProof`）。在 D 之前回复的输家只是输了竞速，不归责；被取消的、连接被关闭的也一样。
   - 为此见证尝试一直读到 D（以前到自身预算为止）。首个路线由客户端自己的 goroutine 读，被见证时把读截断、交给一个新 goroutine 继续读（`inline`/`handoff`），客户端不被拖住。
   - 真实故障里，验证与降级的时间不变（线索时间不变）；按目标回避和内层 charge 推迟到 D（约晚 2 s）。直连（非 TLS）的定路只在输家确实出错时归责。
2. **广泛冷却（rx_degrade.go，每个 fallback 组一个）。**
   - 开始：一次验证判定成员坏、而后面没有成员通过（"widespread problem"），冷却 `rxWidespreadCooldown` = 120 s。开始时撤回该成员在证据窗口（60 s）内得到的按目标回避。
   - 后面成员"本身可疑"也算：它们正在被验证、排队、或最近一次常规测速失败（不合格，不能当对照），而不是已降级。一轮常规测速全员失败时所有成员同时被 cue，互相都不能当对照，以前每个都判 "no later member to compare with"，不冷却，每分钟重复一次。最后一个成员（后面什么都没有）仍然不冷却。
   - 冷却中：不因软证据（目标失败、recheck 失败、级联保护、测速失败）启动验证；不归责（接力的 charge 与回避都跳过，写 debug 日志）；新连接不因"正在验证"离开正常的首选。排队中的验证在出队时丢弃。逐连接接力照常。
   - 提前结束：冷却中的线索改为一次检查（`check`），最多每 `rxCooldownCheckEvery` = 10 s 一次。冷测后面的对照成员，逐个测；有一个在 good-delay 内通过，说明不是全局问题：冷却结束，立即验证该成员（以通过者为首个对照）。都不通过则冷却从现在起再延长 120 s。没有可测的对照时不占用 10 s 间隔。
   - 到期：120 s 内没有检查确认全局问题，冷却结束，日志 "widespread cooldown over"。
3. **单次抖动（observe）。** 常规测速一次超过 2×good-delay 只是抖动，不触发验证；连续两次慢（或前一次失败）才触发。一次失败仍立即触发（保留真实故障的速度）。

### 日志

- 开始：`fb: widespread cooldown for 120s: no verification and no blame unless a later member passes a check (N avoidance(s) of X taken back)`
- 判定：`… verified 2/2 failed but no later member passed: widespread problem, no penalty`；`… and the later members are suspect too (N being verified or failed their test): widespread problem, no penalty`
- 提前结束：`fb: 低倍率 passed a check (150 ms on 低倍率-1) while 甲骨文 failed for 2 targets: not widespread, cooldown over, verifying 甲骨文`
- 到期：`fb: widespread cooldown over: no check found the problem widespread for 120s`
- debug：检查未通过并延长、冷却中不归责、排队验证被丢弃。
- 接力：没有证据时行尾带 ", no penalty"；有证据时照旧 "avoiding it for that target"。

### 测试（rx_widespread_test.go）

- TestRXEvidenceRules：线索与证据的判定表（失败、沉默到 D、预算后回复、被取消、预算内回复、alert、赢家先开始、同节点、赢家比预算慢、成员要全部尝试都有证据）。
- TestRXRelayLoserIsNotBlamed：真实连接；输家在 D 前回复不归责；沉默到 D 才归责；冷却中沉默到 D 也不归责；客户端都立即拿到赢家的回复（包括输家是客户端 goroutine 读的首个路线）。
- TestRXObserveSlowTestTwice：一次慢不验证，两次慢验证，一次失败立即验证。
- TestRXWidespreadCooldown：开始与撤回回避、最后成员不冷却、检查间隔与延长、对照在 2×good-delay 内但不在 good-delay 内仍算全局、对照通过即结束并降级、到期、冷却中不归责、排队验证丢弃、后面成员可疑也算全局、pin 时不检查。
- TestRXWidespreadGlobalSlowdown（虚拟时钟，5 分钟，3 个成员各 2 节点，回复 30–320 ms 对预算 150 ms，探测与测速全部超过 2×good-delay 或失败，首轮测速全员失败，每分钟 recheck 失败）：0 失败、0 降级、只有一次冷却（被延长）、验证只在第一轮、检查间隔 ≥10 s、内层 0 换选、0 charge、外层 0 回避。
- TestRXWidespreadThenOutage：变慢 60 s 后（两轮常规测速之间）甲骨文 断，后面成员恢复正常：甲骨文 在 60 s 那一步（≤5 s）降级，0 失败；双断（低倍率 也断）时 甲骨文 60 s、低倍率 65 s 降级。
- 调整：TestRXVerificationWorkBounded 的"每轮每路径一次对照测量"子测试依次 cue 全部成员，设 `cooldown = 0`（冷却会把第一个之后的 cue 变成检查）。

变异检查（在副本里撤回一处，跑上面的测试）：

| 撤回 | 失败的测试 |
|---|---|
| 证据仍按预算（`rxProven` 换成 `rxCued`） | TestRXRelayLoserIsNotBlamed（输了竞速也被 charge） |
| 不冷却（`rxWidespreadCooldown = 0`） | TestRXWidespreadCooldown 大部分子测试、GlobalSlowdown、ThenOutage |
| 检查永不通过 | ThenOutage（两种都不降级，每 10 s 检查一次）、Cooldown 的提前结束子测试 |
| 冷却中仍归责（去掉 settle 的 `cooling()`） | TestRXRelayLoserIsNotBlamed 的冷却子测试 |
| 可疑的后面成员不算 | Cooldown 的"后面成员可疑"、GlobalSlowdown、ThenOutage（首轮不冷却） |
| 一次慢就触发 | TestRXObserveSlowTestTwice |

根因实验（未提交的测试，副本里运行）：同一变慢场景，关掉冷却（`cooldown = 0`），只看证据规则。5 分钟虚拟时间、两次运行：

| 证据规则 | 内层换选 | 内层组级失败 | 内层按目标记录 | "avoiding it for" 行 |
|---|---|---|---|---|
| 按预算（修改前） | 15 / 15 | 15 / 15 | 24 / 23 | 27 / 25 |
| 沉默到 D（修改后） | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |

两种规则下验证都排了 12 次（关掉冷却时）；有冷却时只有首轮 3 次。

12-10 回放（TestRXOutageReplay20261210，5 次）：0 失败；切换 20:48:10 甲骨文→低倍率、20:51:05（一次 20:51:10）低倍率→优化线路、20:57:00、21:00:00，与修改前相同（修改前 20:51:10，相差不超过一个 5 s 步进）。

### 取舍与未验证

- 冷却开始前已经给出的内层 charge 不撤回（外层只撤回自己的按目标回避），内层自己的级联保护仍然有效。
- 冷却期间真的有成员坏了、而后面成员的常规测速仍失败（不合格）时，检查测不到对照，降级要等后面成员的测速恢复。这与修改前相同（以前没有合格对照同样不能降级），冷却没有加长这段时间。
- 证据推迟到 D：真实故障中按目标回避晚约 2 s 生效；这段时间里新连接仍按计划接力，不失败。
- 实验室复测（global-slowdown 与 outage 场景）尚未运行，由协调方负责。

## 12. 配置重载时延续 Fallback 状态（rx8-widespread：3d295ca5）

### 证据

实验室 results/20261211-005846-config-reload-short-rx8b（12e4cb4e）：A 路径在 00:59:33–01:00:43、01:00:58–01:01:43、01:01:58–01:02:33 三段黑洞；01:00:13、01:01:13、01:02:13 三次 `PUT /configs?force=true`（同一文件）。

- 每次重载后都出现 "CDN: using 甲骨文"：新组从 Unknown 开始，测速历史是空的（节点对象也是新的），按"存活"选回坏掉的 甲骨文，3–6 s 后重新验证、重新降级。
- 回归保持时间从最后一次重新降级算起，甲骨文 在 01:05:19 才回来，比故障结束晚约 166 s。
- CDN 共切换 8 次，低倍率 多承载 194 s；没有新失败（接力兜住了）。
- 重复故障的退避级别（300/600 s）也随重载丢失。

### 修改（rx_carry.go；tunnel/rx_reload.go；constant/rx_relay.go）

- `C.RXHandOver`：tunnel 在 `UpdateProxies` 里先让被替换的组退役（`RXRetire`，在途结果作废），再把它的状态交给新配置里同名的组。`UpdateProxies` 在 `loadProvider` 之前，新组此时还没有流量和测速。
- 旧组在自己的锁下复制出纯值（`rxCarry`：成员名、时间、计数、延迟数组），不含任何 proxy、url-test 或组对象。新组不保留对旧组的引用，旧组照常释放。
- 新组把这些值放在 `inherited`（按成员名）里，第一次见到该成员（选路、计划、回归）时接收（`peekLocked`/`memberLocked` → `adoptLocked`）。远程 proxy-provider 的成员要到 `loadProvider` 之后才出现，所以接收是延迟的。在此之前，未接收的降级状态让回归调度器继续运行（`anyDegradedLocked`）。
- 新组的选路立即按延续的状态：重载后的第一条连接不会去已降级的成员（"CDN: using 低倍率"）。

### 延续什么

按成员名：
- 状态（Good / Degraded），绝对时间：降级时刻、hold（最早返回）、恢复时刻；退避级别。
- 回归连胜，带它所测节点的名字。下一轮回归测到同名节点（成员的 url-test 又选了它）时继续，否则重计。连胜只属于一条路径（§10 第 4 项），所以按名字而不是按节点对象。

整个组：
- 正在进行的广泛冷却（绝对结束时间）。
- 按目标回避（failover 开启时；只带 10 分钟内的）。

### 不延续

- 在途的验证、冷却检查、接力计划：随旧组结束，结果作废。
- 证据与线索计数（最近一分钟的证据）：新组重新收集。
- 否证时间（refutedAt）、pin（上游另有保存）。
- 新成员或改名的成员：从头开始。被删除的成员：状态留在 `inherited` 里直到过期，不会被接收。

### 过期规则

- failover 或 degrade 开关变了：整份丢弃（debug 日志 "not carried over: failover or degrade changed"）。
- 成员状态在被复制后超过 `rxCarryMaxAge` = 5×recover-hold + `rxBackoffReset`（默认 600 s + 30 min = 40 min）才被接收：丢弃。5×recover-hold 是最长的 hold（退避级别 2），`rxBackoffReset` 之后退避本来就会清零。
- recover-hold 改了：按新值和级别重算 hold。good-delay 改了：丢弃延续的连胜（它是按旧阈值测的）。

### 日志

每个组一行 info，只在有值得说的内容时出现：
`fb: state carried over from the previous config: 甲骨文 degraded (back in 85s at the earliest), backoff 1; 低倍率 degraded (hold over), regression 2/5 on 低倍率-3; widespread cooldown (90s left); 12 per-target avoidance(s)`

只延续了 Good 状态时不打日志。

### url-test 一侧

rx url-test 的状态（选中的节点、score window、按节点的 suspect/realFails/targetFails）在重载时同样丢失：url-test 对象和节点对象都是新的，节点的测速历史在节点对象里（上游行为）。实验室日志里每次重载后都是 "using X-1 (score -)"。

这次实验里没有造成伤害：
- 内层没有任何节点被接力证实为坏（内层 "failed for" 0 行）。甲骨文 的节点同时断，外层延续降级后 甲骨文 的内层选择不承载流量。
- 可见的代价：低倍率 每次重载后先回到 低倍率-1（score 约 402），约 10 s 后第一轮测速完成才回到 低倍率-3（约 301）。分别在 01:00:23、01:01:23、01:02:23，三次多余的内层切换，切到较慢但可用的节点，没有失败。

一般情况下的风险：被真实流量证实为坏、但测速能通过的节点，重载后可能再被选中，要接力重新证实（每条连接多一个 T0）。

没有延续 url-test 状态：
- 选中的节点由测速历史算出，只带选择会被第一次选路覆盖。
- 按节点的惩罚表以节点对象为键，要再做一套按名字的延迟接收，超出"小而安全"的范围。

可以作为后续项。

### 测试（rx_carry_test.go、rx_carry_release_test.go）

- TestRXCarryReloadDuringOutage：虚拟时钟复现实验室，降级后 35/95/155 s 三次重载，180 s 故障结束。三次重载都没有 "using 甲骨文"，每次都是 "using 低倍率"；重载后第一条连接走 低倍率；CDN 只切换 2 次（降级、恢复）；甲骨文 降级 1 次；返回时间与不重载相同（都是 4m0s）。日志依次为 "back in 85s"、"back in 25s"、"hold over"。
- TestRXCarryParsedReload：组经 `ParseProxyGroup`（与 config.parseProxies 同一路径）解析两次，节点对象重建，经 `tunnel.UpdateProxies` 安装。
- TestRXCarryBackoff：退避级别 1 延续（hold 300 s），恢复后再次重载、再次降级到级别 2。
- TestRXCarryStreak：同名节点连胜继续（再 3 轮回来），节点改名则重计（5 轮）。
- TestRXCarryMembersByName：改名的成员从头开始、删除的成员不被接收；provider 在重载后才加载时仍接收；超过期限才加载时为新状态，调度器不再等它。
- TestRXCarryOptions：degrade 关、failover 关、rx 关（双向）都不延续；recover-hold 改变时重算；只有 Good 时不打日志。
- TestRXCarryCooldownAndAvoidance：冷却剩余时间与按目标回避延续，过期的回避不带。
- TestRXCarryReleasesOldGroup（`//go:build go1.24`，用 `weak`）：交接之后旧 Fallback 和它的 rxFb 都被回收。两者互相引用，终结器不保证运行，所以用弱指针。
- 稳定性：-race -count=50 全部通过。
- 变异检查（副本里撤回一处）：

| 撤回 | 失败的测试 |
|---|---|
| tunnel 不调用 `RXHandOver` | 全部延续测试 |
| `RXHandOver` 把旧组留在一个全局变量里 | TestRXCarryReleasesOldGroup |
| 接收时不检查期限 | TestRXCarryMembersByName 的过期子测试 |
| 不检查选项开关 | TestRXCarryOptions/failover_off |

### 未验证

- 真实的 `PUT /configs` 与远程 proxy-provider 的加载顺序只按代码推断（`UpdateProxies` 在 `loadProvider` 之前）；实验室复测由协调方负责。
- 系统时钟在重载前后跳变时，绝对时间可能让 hold 变长或变短；期限规则只防止很旧的状态。
- 一个组带多个 provider、只有部分加载时，接收按名字逐个进行，没有问题；但被删除成员的条目要到 40 分钟期限才清掉（每条几十字节）。

## 13. 降级前的持续性确认，按坏的时长定 hold（rx8-widespread）

### 证据

实验室 rx8c（f92dcf91），blip-a-8s（A 路径黑洞 8 s，共 4 次，间隔 150 s）：新失败 1（上游 85），但 CDN 在 低倍率 上多待了 492 s（1.5 GB），上游只多 4 s。rx.log：每次 8 s 的抖动约 5 s 内被验证并降级；返回要等 120 s hold 加 5×15 s 回归，约 134 s；下一次抖动在返回后 8 s 到来，退避升到 1 级（300 s）。blip-ab-8s/20s：组在 优化 上待 126/250 s（上游 52/116 s）。

问题有两点：一是验证只看一个时刻，8 s 的抖动和长时间故障得到同样的处罚；二是 hold、回归轮数和退避窗口都是固定的，和故障实际持续多久无关。

### 修改 1：确认门（rx_degrade.go `verify`/`confirmDue`/`runConfirm`）

- 验证判定成员坏（所有路径失败，后面有成员作对照通过）时不立即降级，而是安排一次确认，时间是"本次坏的第一个证据" + `rxDegradeConfirm` = 10 s。日志：`fb: A failed for 2 targets, verified: 1/1 failed [failed], control B 150 ms: degraded if still failing in 9s`。
- 第一个证据 `badSince`：入队验证的那条线索，或之前一分钟内的成员证据（memberCue 的记录），只取上一段结束（`epEnd`：否证、确认清除、返回）之后的。
- 确认窗口内：成员保持 suspect（`verifying`），新连接从下一个成员开始（与"being verified"相同）；接力照常保护每条连接。确认对同样的路径重新测一次，路径仍全部失败时再测一次对照。
  - 仍失败且对照通过：降级（`degraded (...; still failing 10s after the first evidence [...], control ...)`）。
  - 有路径通过：不降级、不计退避，组立即回到正常选路。日志：`fb: A transient, not degraded (...; passing again 10s after the first evidence [150 ms]; 2 per-target avoidance(s) taken back)`。这一段的成员证据清空，从 `badSince` 起的按目标回避收回（这些回避是整个成员断开造成的，不是目标本身的问题）。不设否证静默期，抖动的成员下次有证据时会再次被验证。
  - 仍失败但没有对照通过，或成员、路径已变化：不降级（debug 日志）。
- 直接通过（hard bypass）：验证结束时第一个证据已经超过 10 s（证据持续出现），立即降级，不再另等 10 s。已经观察到的时间不重复计算。
- 触发：生产环境用 `time.AfterFunc` 定时；另外每次 observe（每秒最多一次，连接触发）和每次回归轮也会检查到期的确认。测试里由虚拟时钟驱动（`e.confirm()`）。
- 退役的组不再运行确认；确认不延续到新配置（与在途的验证一样作废）。

### 修改 2：hold 和回归轮数按坏的时长（`holdLocked`/`roundsLocked`）

- 坏的时长 = `lastBad − badSince`。`lastBad` 是最后一次失败的观察：验证、确认、失败的回归轮，以及降级期间到来的线索。回归轮开始通过后，它不再增加。
- 0 级退避：hold = clamp(2 × 坏的时长, `rxMinHold` = 20 s, recover-hold)，从降级时刻算起，随坏的时长增加而动态变长。降级日志写 `back in 20s at the earliest (hold twice its bad time, 20-120s)`。
- 坏的时长 < `rxShortOutage` = 60 s（且退避为 0 级）：需要 `rxShortChecks` = 3 轮（不超过 recover-checks），间隔 min(recover-interval, `rxShortInterval` = 10 s)。≥ 60 s：仍按 recover-checks 和 recover-interval（默认 5 轮、15 s）。
- 调度器的 tick 改为 `rxRegressTick` = 5 s（recover-interval 更小时取后者）。每个成员按自己的间隔测量（`lastRound`），轮次之间留半个 tick 的容差。
- 1、2 级退避仍是 300/600 s，5 轮、15 s。
- 返回日志：`A recovered (3 rounds, ...), back from B (bad 12s, hold 24s, 2 per-target avoidance(s) taken back)`。返回时同样收回这一段的按目标回避。

### 修改 3：退避

- 只有已经通过确认门的降级才会调用 `degradeLocked`，抖动（transient）不计入退避。
- 退避窗口 = min(2 × 上次 hold, `backoffWindow` 10 min)，上次 hold 是 `lastHold`，在返回时记下。150 s 间隔的短抖动（hold 20–40 s）不升级；flap-path-a 那样返回后很快再坏的情况仍升级到 300/600 s。30 min 清零规则不变。

### 延续（rx_carry.go）

- 降级成员带 `badSince`、`lastBad`、`lastHold`；新组用同样的规则计算 hold 和轮数。日志按算出的值写，例如 `back in 20s at the earliest`、`regression 2/3 on X`。
- 不是降级状态的成员（包括在确认窗口内的）不带这一段的时间：确认随旧组作废，新组遇到证据会重新开始。
- `lastHold` 跟随成员延续，所以重载后退避窗口仍按 2 × 上次 hold 计算。

### 测试的生产模式与固定模式

`newRXDeg` 默认是 §13 之前的机制（`degradeConfirm` = 0，`fixedHold` = true），这样已有的验证、回归、冷却、延续测试检验的仍是它们原来针对的机制。`e.gate()` 打开生产行为。12-10 回放、所有新测试，以及 TestRXCarryParsedReload（经 `ParseProxyGroup` 用真实默认值），都在生产模式下运行。

### 结果（虚拟时钟，三成员 A/B/C，每秒一条连接经真实接力，回归 tick 5 s，默认选项）

| 场景 | 失败 | 降级 | 每次抖动离开 A | 抖动结束后回到 A | 退避 |
|---|---|---|---|---|---|
| A 8 s ×4，间隔 150 s | 0/640 | 0（4 次 transient） | 9 s（在 B） | 2 s | 0 |
| A+B 8 s ×4 | 0/640 | 0 | 9 s（在 C） | 2–3 s | 0 |
| A 20 s ×4 | 0/640 | 4 | 39–41 s | 22 s | 0 |
| A+B 20 s ×4 | 0/640 | A 4，B 4 | 37–41 s（在 C） | 22 s | 0 |
| flap A（下/上 30–90 s，固定序列） | 0/900 | 2 | — | — | 升到 1 |
| 12-10 回放 | 0/301 | — | — | — | — |

12-10 回放的切换与之前相同：20:48:10 甲骨文→低倍率、20:51:05 低倍率→优化线路、20:57:00、21:00:00。降级比之前晚约 5 s（证据加 10 s）；组在验证开始时就已离开 甲骨文（suspect），所以 "group off 甲骨文" 仍是 10 s。长故障的返回不变：120 s hold，5 轮。

20 s 抖动时测到的坏的时长是 12 s，而不是实际的约 18 s：降级后的第一轮回归在 10 s 后才到，那时 A 已恢复。所以 hold 是 24 s。这个低估最多是一个回归间隔。

### 测试（rx_confirm_test.go、rx_blip_test.go）

- TestRXConfirmTransient：确认窗口内 suspect，新连接从 m2 开始；确认时通过，变为 Good，立即回到 m1，回避收回，只重测原叶子（通过时不测对照）。
- TestRXConfirmStillFailing：重测两个叶子和对照，降级，hold 20 s。
- TestRXConfirmBypass：第一个证据已有 10 s，验证时直接降级；上一段（transient）的证据不算进新的一段。
- TestRXConfirmAfterReturn：返回后 60 s 内再坏，旧证据（仍在 60 s 窗口内）不会让新的一段跳过确认。
- TestRXConfirmControlFails（负向）：确认时对照也失败，不降级。
- TestRXConfirmNotEarly（负向）：确认到期前的 confirmDue 和回归轮不测量；退役的组不再测量。
- TestRXHoldProportional：坏 10 s → hold 20 s、3 轮、10 s；坏 30 s → hold 60 s，第 3 轮通过时 hold 未到，要等下一轮；长故障 → 120 s、5 轮、15 s；按自身间隔测量。
- TestRXBackoffTwiceLastHold：上次 hold 20 s，返回 41 s 后再坏是 0 级；中间的 transient 不计；返回 25 s 后确认的再坏是 1 级（300 s，5 轮）。
- TestRXBlipA8s / AB8s / A20s / AB20s / FlapPathA：上表的场景。
- 已有测试：TestRXOutageReplay20261210 改为生产模式；TestRXCarryParsedReload 改为生产模式（先确认再降级，延续日志为 "back in 20s"）。其余不变。
- 稳定性：新测试与回放 -race -count=10 通过。
- 变异检查（副本里撤回一处）：

| 撤回 | 失败的测试 |
|---|---|
| 没有确认门 | BlipA8s、BlipAB8s、全部 Confirm、HoldProportional、BackoffTwice、CarryParsedReload |
| 退避窗口仍是 10 min | BlipA20s、BlipAB20s、BackoffTwice |
| 不用之前的成员证据（不能直接通过） | ConfirmBypass |
| 不按 `epEnd` 过滤旧证据 | ConfirmAfterReturn |
| hold 固定为 recover-hold | BlipA20s、BlipAB20s、ConfirmStillFailing、HoldProportional、BackoffTwice、CarryParsedReload |
| 短故障不减少轮数 | BlipA20s、BlipAB20s、HoldProportional |
| transient 不收回回避 | ConfirmTransient |
| 失败的回归轮不更新 `lastBad` | HoldProportional、OutageReplay20261210 |

### 未验证 / 疑点

- 实验室未跑（由协调方负责）。虚拟时钟场景里，"离开 A 的时间" 用组的选择（`f.Now()`）计。按目标回避让个别目标在组选择之外走后面的成员。现在 transient 和返回都会收回这一段的回避，但抖动期间已经建立的连接仍留在 B/C 上，直到连接结束。实验室按字节计，可能比这里多。
- 按目标回避原来在返回后仍保留 10 min。这次在 transient 和返回时收回从 `badSince` 起的回避。如果某个目标在这个成员上真的被封，返回后它会再走一次接力（多一个 T0），然后重新被回避。
- 确认窗口内成员一直 suspect。如果另一个成员在这期间被验证且没有对照通过，这个成员会算作 "suspect peer"，可能促成一次广泛冷却判定（与原来"正在验证"的成员相同）。
- `time.AfterFunc` 的闭包让退役的组最多再保留 10 s（之后 confirmDue 看到 retired 直接返回）。
- 降级期间才到的线索、失败的回归轮会延长 `lastBad`。回归轮之间（10/15 s）的坏不会被看到，所以坏的时长最多低估一个回归间隔。

## 14. 评审 3 的修复（rx8-widespread：44d3d31c、12ed1561、a614905c、620cfb19）

评审报告：Codex 第 3 轮，对象是 7992c5bf。评审用 overlay 写的复现测试改成了回归测试，放在 rx_review3_test.go 和 tunnel/rx_reload_test.go。

### 1. 交接后，已经 EOF 的输家不再读第二次（44d3d31c，严重）

- 问题：首路由客户端 goroutine 内联读取。后路取胜时，`commitLocked` 把首路的读期限设为现在，并标记 `handoff`。首路回复还不完整（`rxReplyMore`）时，代码会另起 goroutine 继续读。即使首路已经收到真实 EOF 或其他终止错误，也照样续读。Snell 连接池的流在逻辑 EOF（零长度块）时标记 `peerClosed`，关闭后就回到池里。如果此时期限包装器（common/net/deadline）还有一次底层读在等待，这次读会吃掉下一个会话的回复。
- 修改：只有满足以下全部条件时才续读：本次交接设了期限、错误是超时、当前时间还在见证结束时间（witEnd）之前。也就是说，读是被交接自己的临时期限打断的。EOF 和其他错误都是最终结果，直接按见证结束处理并关闭连接。这样，物理连接在读结束之前不会被关闭，也就不会被复用。
- 测试：TestRXRelayNoReadAfterEOF（内存管道），TestRXRelaySnellNoReadAfterEOF（真实的 `snell.Pool`、`PoolConn` 和期限包装器）。在旧代码上两个都失败，已验证。

### 2. 冷却代次（12ed1561）

- `coolGen`（atomic）在广泛冷却开始时递增（`coolStartLocked`）。递增时：
  - 所有处于 suspect 的成员（排队、正在验证、等待确认）都不再 suspect；
  - 确认取消，`ms.confirm = nil`，统一的确认定时器重新对准；
  - 不是 Degraded 的成员，本段证据结束。
- 验证任务在入队时记下代次。工作者和 `verify` 在提交前比对，代次变了就作废，打 debug 日志 `verification void, a widespread cooldown started meanwhile`。冷却开始的 info 日志写明清掉了几个："… N pending verification(s) or confirm(s) dropped)"。
- 内层归责：`settle` 在检查冷却的同时读出代次。改为调用 `chargeIf(…, valid)`，`valid` 只读 atomic。url-test 在自己的锁里、写入之前调用它，代次变了就不归责。锁序不变：`rxFb.mu` 内不调用 `charge`，url-test 的锁内也不取 `rxFb.mu`。
- 行为变化：TestRXWidespreadCooldown 里，冷却开始时正在进行的另一个验证，以前会照常给出结论，现在作废。测试已按新行为更新。

### 3. 确认时尝试其他对照（12ed1561）

- `rxConfirm` 保存验证时冻结的后位对照列表。确认时先新测原对照。原对照不通过时，用 `findControl` 依次试其余对照（排除原对照）。
- 提交前核对实际通过的那个对照：仍是成员、仍在原路径上（`stillOn`），并且不是 Degraded，也没有在被验证或等待确认。
- 日志写实际用到的对照。

### 4. 确认门按成员自己的样本时间（12ed1561）

- `verify` 在成员自己的路径测完时记下 `sampleAt`，之后才测对照（对照串行，可能要十几秒）。确认门和 `lastBad` 都用 `sampleAt`。
- 判定规则：
  - `sampleAt` 已经过了 `badSince + 10 s`：直接降级。
  - 否则在 `max(到期时间, 现在)` 确认。失败样本比门槛还旧时（对照测完已经过了门槛），立即重测。
- `runConfirm` 也用重测时成员自己的样本时间。
- 可信的通过结束证据段：成员的常规测速通过（不超过 2×good-delay、非零）且样本是新的时，在 observe 里把 `epEnd` 设为样本时间。之前的线索记录不会再把新的一段往前算。只有在成员没有被验证、没有等待确认、不是 Degraded 时才这样做。
- 晚于组时钟的样本不结束证据段。生产中不会出现，但测试混用了真实的样本时间和虚拟时钟。

### 5. 重载窗口（a614905c）

- 采用第一种方案：`UpdateProxies` 在 configMux 写锁内先让旧组退役并完成交接，再发布新映射。没有任何读者能看到一个还没拿到状态的新组。
- 锁序：rx 代码不取 tunnel 的锁（outboundgroup 不导入 tunnel）。`RXRetire` 和 `RXHandOver` 都不阻塞，只取旧组锁、新组锁和 url-test 锁，所以放在 configMux 内是安全的。
- 合并式接收（本地已有条目时合并）没有实现。发布之前新组没有读者，这种情况不会再发生。
- 测试：TestRXHandOverBeforePublish 在交接回调里查看 `Proxies()`，新映射此时不可见。把顺序改回旧代码后该测试失败，已验证。

### 6. 晚加载成员的按目标回避（a614905c）

- 交接来的回避按成员名放进 `parked`，不再直接进活动表。observe 按当前成员名修剪的是活动表，`parked` 不受影响。
- `avoidedLocked` 也查 `parked`，所以尚未出现的成员一样算被回避。成员第一次出现时（`adoptLocked`）合并进活动表，沿用原时间（TTL）和容量上限（`markAvoidLocked`）。
- `unavoidLocked` 同时收回 `parked` 里的条目。再次重载时，`snapshot` 把 `parked` 一并传下去。
- 测试：TestRXCarryAvoidanceLateMember，覆盖晚加载、observe 修剪、再次重载传递、过期清扫。

### 7. 冷却检查冷测"只因常规测速失败"的后位成员（620cfb19）

- `controls` 另外返回只因上次常规测速失败而 suspect 的后位成员（不在验证中，也没有等待确认）。冷却检查在合格对照之后冷测它们，检查本身仍是每 `checkEvery` 最多一次。
- 通过时：冷却结束，该成员从 Unknown 变为 Good，于是能作为随后那次验证的对照。
- 提交时做身份复核：被线索的成员或通过的成员已被 provider 替换时，结果作废。这就是"provider 在检查期间替换成员"那一项中便宜的部分。
- 行为变化：TestRXWidespreadCooldown 的"后位也 suspect"一例，原来是"检查没人可测"，现在冷测 m2、m3（都失败），冷却继续，下一次检查在 `checkEvery` 之后。

### 8. 每组一个确认定时器（12ed1561）

- `armConfirmLocked` 让一个可停止的定时器对准最早的待确认时刻。用 token 防止一个已触发、但还没拿到锁的旧回调清掉新定时器。退役时在同一把锁下停止它，确认、冷却开始、`confirmDue` 之后都会重新对准。
- `after` 改为返回 stop 函数。
- TestRXCarryReleasesOldGroup 改为打开确认门，并在退役时留一个待确认（真实 10 s 定时器）。不停止定时器时该测试失败，已验证。

### 9. 清扫（a614905c）

observe 调用 `sweepCarriedLocked`：超过 `rxCarryMaxAge` 的未接收成员、超过 TTL 的 `parked` 回避都会清掉，不再只靠回归调度器。

### 推迟

- 最后一条见证结束时，可能丢掉预算到期的线索（评审"[重要]"第二项）：没有修。需要让认领线索时同时持有组引用，或给回调独立的引用计数。窗口很小，后果是某个目标少一条线索，不是错判。
- provider 在冷却检查期间替换成员：只做了提交时的身份复核（见第 7 项），没有引入检查代次。
- provider 完整加载后清除确定已删除的名字：没有做。过期清扫兜底。
- `recover-interval` 小于 10 s 时，半个 tick 的容差（§13）可能让两轮相隔约 5 s（评审观察）。没有改。

### 结果

- `go vet` 通过；`go test -race -count=1 ./adapter/... ./tunnel/... ./constant/... ./component/dialer/...` 全部通过。
- 12-10 回放和 blip 场景与 §13 相同：
  - 回放：0/301 失败，切换时间 20:48:10、20:51:05、20:57:00、21:00:00。
  - A 8 s：每次抖动离开 A 9 s，0 次降级。
  - A+B 8 s：9 s（在 C）。
  - A 20 s：41 s，抖动结束后 22 s 回来。
  - A+B 20 s：40–41 s（在 C），22 s。
  - flap：退避升到 1 级。
- 变异检查（副本里撤回一处）：

| 撤回 | 失败的测试 |
|---|---|
| 交接仍对 EOF 续读 | RelayNoReadAfterEOF、RelaySnellNoReadAfterEOF |
| 冷却开始不清 suspect / 确认 | ConfirmDroppedByCooldown、WidespreadCooldown |
| verify 不比对冷却代次 | VerifyDroppedByCooldown、WidespreadCooldown |
| `chargeIf` 不检查 valid | ChargeVoidAfterCooldown |
| 确认不试其他对照 | ConfirmOtherControl |
| 不核对对照在提交时仍可用 | ConfirmOtherControl |
| 确认门不用自己的样本时间 | GateOnOwnSample 及全部确认门、blip 测试 |
| 常规测速通过不结束证据段 | PassEndsEpisode |
| 退役不停定时器 | CarryReleasesOldGroup |
| 先发布再交接 | HandOverBeforePublish |
| 冷却检查不测 stale 后位 | CooldownCheckStaleLater、WidespreadCooldown |
| 通过后不把它标为 Good | CooldownCheckStaleLater、WidespreadCooldown |

工作者对任务代次的检查撤回后没有测试失败：同一代次在 `verify` 里还会再比对一次，那一处由 VerifyDroppedByCooldown 覆盖。

### 未验证

- 实验室未跑（由协调方负责）。真实 Snell 服务端加完整接力时，第 1 项缺陷的发生频率只按评审的辅助复现推断。
- 冷测"只因常规测速失败"的后位成员会多一些探测：每次检查最多每个后位一个冷探测，检查本身最多每 10 s 一次。
- configMux 写锁内的退役和交接时长与成员数成正比（复制值），没有在大配置上测过。

## 15. 只有 ServerHello 不算赢（rx8-widespread，第 1 层）

### 问题

pmtu-blackhole 实验中，rx8e 有 727/3034 次失败，rx8/rx8d 是 0。差别在 url-test 内层选到的节点（-6 → -5），不在代码。甲骨文-1/-5 是 VLESS Reality + xtls-rprx-vision 节点。Vision 对前几帧做填充，所以填充过的 ServerHello 有时能通过 MTU 1300，证书那一段 flight 却总是过不去。旧代码在 ServerHello 完整、能解析时就提交。提交之后没有证据、没有回避、没有线索，客户端只能等到超时。

### 规则（rx_tls.go `rxJudgeReply`，rx_relay.go `service`/`rxReadReply`/`onHello`）

- ServerHello 完整、能解析、不是 HRR，但后面还没有更多数据时，判为新结论 `rxReplyHello`（暂定）。这时不提交，也不向客户端转发任何字节。
- **赢**：
  - ServerHello 所在记录之后，又收到一个完整且合理的记录头（5 字节）：内容类型 20–23（CCS、alert、握手、加密记录），版本 0x03 0x00–0x04，长度 1 到 2^14+256（`rxFollowHeader`）。不合理的字节（如 "HTTP/"、超长记录）让回复无效（`rxAtInvalid`），不算赢；头只到一部分时，已到的字节也按这几条检查；
  - 或者 ServerHello 所在记录里后面还有握手消息（TLS 1.2 常把 ServerHello、Certificate……、ServerHelloDone 放进同一条记录），并且这条记录已经收完整。

  满足任一条件后，缓冲的字节照常转发并提交。
- **HRR**（random 等于 RFC 8446 4.1.3 的固定值）：和以前一样，单独一个就赢。服务器收到 HRR 后要等客户端发新的 ClientHello。
- **停顿**：暂定之后，每次读到新字节，读期限就改为"现在 + 停顿预算"，但不超过计划截止时间。期限到了还没有更多数据，就算停顿：
  - 状态记为 `rxAtTimedOut`，`stalled=true`；
  - 错误写成 "nothing for Nms: i/o timeout"；
  - 回复不保留，停顿路由的字节一个都不会到客户端；
  - 计划继续：没有后面的尝试在跑，就马上开始下一个。

  停顿和"没有回复"一样处理：胜者公平（开始不早于它，并在它的预算内回答）时，它是证据（按目标回避，以及内层 `chargeIf`），同时也是线索。中继日志写成 "stalled after its ServerHello (…)"。
- **停顿预算**：`rxStallBudget` = clamp(2 × 这次 ServerHello 用的时间, 300 ms, 1000 ms)。ServerHello 用的时间从重放 ClientHello 的写入开始算，到 ServerHello 完整为止。这是这条路由对这个目标的实测往返时间。如果代理是在第一次写入时才连目标，这个时间还包括代理连目标的时间，所以预算偏宽。没有改用 url-test 的中位延迟：它不是这个目标的路径。常量：`rxStallMin` = 300 ms，`rxStallMax` = 1 s。
- **缓冲上限**：`rxReplyReadSize` = 16 KiB。缓冲满时：
  - ServerHello 所在记录还没收完、后面还有内容（`rxJudgeReplyTail` 的 tail，记录最多 18 KiB）：再读 1 个字节。读到就算赢，这个字节也交给客户端；读到 EOF、停顿或其他错误，就是失败。EOF 和填满缓冲的字节在同一次读里到，还是在下一次读里到，结论一样；
  - 其他情况（包括正好填满缓冲、后面什么都没有的暂定 ServerHello）：无效，和以前"没有这么大的 ServerHello"一样。
- **期限竞争**：`onHello` 在 `c.mu` 内设读期限，而且只在状态是 `rxAtReading` 时设。提交在同一把锁内给输家设交接或见证期限，所以停顿期限不会盖掉交接期限。见证不用停顿预算：暂定的见证一直读到 witEnd，到时候还没有更多数据才算被证明。见证的读在 witEnd 之前超时，都只是被更早的期限打断：可能是交接的期限，也可能是提交改期限时刚好到期的停顿期限。这时它在自己的 goroutine 里继续读到 witEnd（不再只限内联交接，`handoff` 字段已删）。EOF 和其他错误仍然是最终结果（§14 第 1 项）。
- **不变**：
  - 非 TLS 的第一个回复；
  - ServerHello 之后 EOF 或其他错误：和以前的部分回复一样，算失败，回复保留给 §12.3；
  - 计划截止时间。所有路由都暂定后停顿或失败时，给出原来的 "all failed" 错误。

### 测试（rx_hello_test.go，rx_review2_test.go TestRXJudgeReply）

- 夹具：`rxServerHello` 现在是 ServerHello + CCS，一次写出。`rxBareServerHello` 是原来的单独 ServerHello。原有测试读的就是 `len(rxServerHello)` 字节，所以 12-10 回放和 blip 的代码和期望都没有改。
- TestRXRelayServerHelloThenStall：首路由发完整 ServerHello 后停住，不发 EOF；第二路由回完整 flight。
  - 分两种首路由：单独 ServerHello；带 X25519MLKEM768 key share、约 1200 字节的 ServerHello（pmtu 形状）。每种都跑 TCP 和管道。
  - 检查：客户端只收到第二路由的字节；链是 second；用时不到 800 ms，而且不少于 300 ms（推进计划的是停顿，不是 1 s 的 T0）；首路由按目标被回避；日志有 "stalled after its ServerHello"。
- TestRXRelayServerHelloThenStallRaced（goroutine 路径）：a0 无回复，a1 在 T0 开始，暂定后停顿；a2 在 a1 停顿时开始（约 450 ms），不等自己的槽位（1150 ms）。
- TestRXRelayServerHelloFollowUp，各变体：

| 变体 | 结果 |
|---|---|
| ServerHello 和 CCS 分开，相隔 20 ms | 首路由赢 |
| ServerHello 之后，下一条记录 600 ms 后才到 | 停顿，第二路由赢 |
| 单独一个 HRR | 首路由赢（不变） |
| TLS 1.2 简略握手（ServerHello，10 ms 后 CCS + Finished） | 首路由赢 |
| TLS 1.2 完整 flight 在一条记录里 | 首路由赢 |
| 这条记录只到一部分 | 停顿 |
| 缓冲满时记录还没收完 | 首路由赢 |

- TestRXRelayServerHelloNoAddedLatency：从服务端写到客户端读完，30 次的中位数。本分支约 5 µs，c4d8ec81 约 5 µs，增加的延迟约等于 0。
- c4d8ec81 上（同样的测试文件，再加一个只补名字的 shim）：ThenStall 4 个子测试、Raced、"下一条记录在预算之后"、"记录只到一部分"、TestRXJudgeReply 都失败。HRR、TLS 1.2 完整和简略、分开到达、缓冲上限这几个本来就会赢，在旧代码上也通过。

### 审计修复（23bcee9c 之后）

Codex 对 23bcee9c 和 0f18ebd2 的审计测试（原样断言错误行为）改成了 rx_audit_test.go 里的回归测试，断言正确行为：
- TestRXAuditFollowupFraming：
  - "HTTP/"、超长记录、长度为 0、类型 24、版本 3.5 或 2.x 都无效；
  - alert 和长度 2^14+256 的记录算赢；
  - 合理的半个头仍是暂定；
  - 正好填满缓冲的单独 ServerHello 无效；
  - 记录跨过缓冲：EOF 不管同读还是下一读，都是失败；再来一个字节就赢，并保留这个字节。
- TestRXAuditBackgroundWitnessPreviousTimeout（goroutine 路径）：暂定的见证在 450 ms 后收到 CCS，没被证明。旧代码里，停顿期限的超时和提交设见证期限赛跑，见证会被判成被证明。
- TestRXAuditWinningReplyAndDeadline：审计的对照，原样保留。
- 在 0f18ebd2 上，前两个（以及 §16 的两个）都失败，对照通过。

### 未验证 / 疑点

- 实验室未跑。
- 丢包时的误判：如果 ServerHello 后面那个段丢了，恢复时间（RTO 最小 200 ms 再加 RTT）可能超过 300 ms 的下限。这时一次健康的握手会被判成停顿。它会被重试；如果胜者公平，它还会被归责。目前只按预算推断，没有测过丢包率。
- 一条 TLS 1.2 记录收到一半就停：会被正确判成停顿。但如果 ServerHello 后面那条记录的头到了、内容停了，仍然算赢，客户端照旧超时。第 1 层只看 ServerHello 后面是否紧跟着更多数据。

## 16. 确认时，一次探测通过不一定算瞬时故障（rx8-widespread，选项 b）

### 问题

旧逻辑：确认时只要有一条路径的冷探测通过，就判为瞬时故障（transient），并且：
- 收回本段的按目标回避；
- 清空证据；
- 结束本段；
- 成员标为 Good。

但 pmtu 黑洞这类故障下，小的探测（204）能通过，真实的 TLS flight 却过不去。单凭一次通过，就把真实流量得出的回避全部撤回了。

### 修改（rx_degrade.go `runConfirm`）

确认时，有路径通过（`decidable && bad < len(paths)`），同时满足下面任一条件，就不判为瞬时故障：
- 成员是 url-test，它当前的节点（`firstPath`）最近一次常规测速失败了（`rxHistoryFor(节点, url-test 的 testUrl)` 的最后一个样本延迟为 0）。冷探测不写历史，所以这里看的是常规测速。
- 从验证取样到现在，接力为这个成员新加了按目标回避（`avoidedSinceLocked(name, c.armedAt)`）。`armedAt` 是 `verify` 取样的时间，所以触发这次验证的那些证据不算在内。

这时的处理：
- 不降级，也不清除：证据、回避、本段的开始时间都保留；
- 不进入安静期（不设 `refutedAt`），下一条证据会马上再验证；
- 不标为 Good，不再 suspect，确认结束；
- Info 日志：`m1 passing again [120 ms] but its node l1 failed its last test: not degraded, not a transient (test cue)`，或者 `... but N target(s) proven bad since the verification ...`。

其他分支不变：仍然失败且对照通过就降级；无法判定或没有对照通过就是 refuted。

### 确认用成员当前的选择（审计第 2 项）

确认时先取 `firstPath(m)`。成员的 url-test 自验证以来重新选过（选择代次变了），就只测当前节点，不再测验证时冻结的路径（那些路径说明不了当前选择）。当前节点通过，就按瞬时故障处理，但仍受上面的自身证据规则约束（看的就是当前节点的常规测速）；当前节点也失败且对照通过，就降级。

### 确认期间被丢掉的线索（审计第 3 项）

成员等待确认时是 suspect，这期间到达的线索（例如 "failed for 2 targets"）在 `cue` 里会被丢掉。现在把它记在 `heldCue`/`heldBy`。确认结束时：
- 降级：丢弃这条线索；
- 其他结果（瞬时故障、证据保留、无法判定）：马上用这条线索重新入队验证（`enqueueLocked`）。它不受安静期限制，因为它早于这次结论。没有固定（pin）才这样做。
- 冷却开始（`coolStartLocked`）时，和确认一起清掉。

确认结束后各种结果下的成员状态，以及 plan() 是否把它当作可用（`eligibleLocked`）：

| 结果 | 状态 | 可用 |
|---|---|---|
| 降级 | Degraded | 否 |
| 瞬时故障 | Good（原来是 Unknown 时） | 是 |
| 证据保留，没有被丢掉的线索 | 原来的状态（Unknown 或 Good），不 suspect，证据和回避都在 | Unknown 只在外层测速存活时可用，Good 可用；被回避的目标照旧跳过它 |
| 无法判定，或没有对照通过 | 原来的状态，有 `refutedAt` 安静期 | 同上 |
| 有被丢掉的线索（非降级结果） | 马上重新验证，suspect | 验证结束前不可用；验证再给出上面某个结果 |

只考虑 rx url-test 内层：我们的内层组都是 rx url-test（`failover: true`）。普通 url-test 内层的情况（审计的 TestRXAuditConfirmPlainURLTest）没有处理。

### 测试（rx_confirm_b_test.go）

- TestRXConfirmNotTransientNodeFailing：url-test 的两个节点最近一次常规测速都失败了，所以 url-test 停在 l1。确认时 l1 探测通过，结果不是瞬时故障，回避保留。
- TestRXConfirmTransientNodePassing（反例）：当前节点 l1 的常规测速是通过的，失败的 l2 不是它的选择。结果仍判为瞬时故障，回避收回。
- TestRXConfirmNotTransientProofsMeanwhile：验证 3 s 后，接力又证明它对 b.example 不行。确认时探测通过，结果不是瞬时故障，a.example 和 b.example 的回避都保留。
- TestRXConfirmTransientOtherProofs（反例）：确认窗口里只有别的成员的证据。结果仍判为瞬时故障。
- TestRXConfirmTransient 本身也是反例：唯一的证据早于验证。结果仍判为瞬时故障。
- 变异检查：去掉新分支后，两个正例都失败，反例都通过。
- rx_audit_test.go：
  - TestRXAuditConfirmStaleSelection：url-test 改选了健康的 l2，确认测的是 l2，结果是瞬时故障（Good）；改选后的节点也失败时降级。
  - TestRXAuditConfirmDroppedCue：确认窗口里来的 "failed for 2 targets" 在确认后马上验证。探测记录是 [m, m]，最后 Good、refuted，b.example 的回避保留。反例：窗口里没有线索时，只测一次。

### 未验证 / 疑点

- 在 pmtu 场景，url-test 的常规测速多半也是小响应，可能照常通过。这时第一个条件不起作用，只能靠确认窗口里的接力证据。确认窗口里成员是 suspect，新连接从后位开始，所以这段时间里的证据可能很少。
- 没有加第二轮确认。保留下来的证据会在下一条证据到来时触发新的验证；验证本身照旧可能因为探测通过而被判为 refuted。按要求只改了确认门。

## 17. 确认和回归时，加一次对真实目标的 TLS 握手（rx8h，PMTU）

### 问题

PMTU 黑洞下，小的 204 探测能过，满大小的分段却丢了。`runConfirm` 和 `regressRound` 都只看这个 204：
- 确认时判为 transient：回避被收回，组回到这个成员，接下来几分钟失败率 36–62%；
- 已经降级的成员，hold 一到期，回归轮照样通过，回来后又失败。

§16 的选项 b 在这里基本不起作用：节点自己的常规测速也是小响应，能过；确认窗口里成员是 suspect，新连接不走它，也就几乎没有新回避。

实验室证据（pmtu-blackhole rx8g rc4 r1）：06:55:15 前后，CDN 对 甲骨文 记了 18 条以上按目标回避。一分钟后，recheck 线索触发验证，06:56:26 确认的结果是 `transient, not degraded (recheck failed twice; passing again 10s after the first evidence [520 ms]; 0 per-target avoidance(s) taken back)`。这些回避早于这一段的开始，所以一条也没收回，但也没有派上用场。

### 修改

1. **回避记录样本**（rx_degrade.go `memberProof`，rx_relay.go `settle`）
   - 新增 `avoidAddr`：目标 → 成员 → 一个具体的 host:port。和 `avoid` 的条目一一对应，只记域名目标。
   - 样本来自接力，而且只在赢家的 ServerHello 赢了竞速（`rxCommitValid`，说明目标确实是 TLS）时才记，用的是原连接的域名和端口（`rxShakeAddr`）。直接定路（`settleLate`，首包可能根本不是 TLS）和 IP 目标都不记。
   - 生命周期跟着回避走：淘汰、过期或成员消失（`pruneAvoidLocked`）、收回（`unavoidLocked`）时一起删；查找时还会再核对回避是否仍然有效。条目数不会超过 `avoid`（rxMaxTargets）。
   - 不延续：重载时 `rx_carry.go` 只带回避，不带样本，没有改。新组里这些回避没有样本，行为和 rx8g 一样。
2. **选目标**（`shakeAddrLocked`）：在成员仍然有效（10 min TTL 内）的按目标回避里，**域名目标至少 `rxEscalateTargets` = 2 个**时，取最新一条带样本的；否则不握手。包括确认窗口之前、这一段开始之前的回避。只有一个域名时不握手：那更像是一个网站封了这个成员，而不是成员本身的路径有问题（和成员线索的门槛相同）。
3. **握手**（`rxTargetHandshake`）：经路径叶子的 `DialContext`（带测速标记）连到样本的 host:port，用 Go `crypto/tls` 客户端，SNI = 样本主机，`InsecureSkipVerify`，不发应用数据。握手完成算通过；出错或超时算失败。超时 = 探测超时（`probeTimeout`，默认 2 s）。占用组的探测名额（`s.sem`）。
4. **确认**（`runConfirm`）：有路径的 204 通过、且有样本时，经第一个通过的路径做一次握手。
   - 握手失败：按"仍然坏"（`stillBad`）处理，之后和"所有路径都失败"走完全一样的流程：测对照，对照通过就降级；没有对照通过，就是原来的"无法判定或没有对照"（设 `refutedAt`，不收回回避）。
   - 握手通过：原逻辑不变（transient，或 §16 的"证据保留"）。
5. **回归**（`regressRound`）：在锁内为每个成员取样本。叶子的 204 在 good-delay 内通过、且有样本时，在同一个名额里接着做握手。
   - 握手失败：这一轮算失败（`regPasses` 清零、`lastBad` 更新），记一条 Info；
   - 握手通过：原逻辑不变。
6. 每次确认、每个成员每轮回归最多一次握手。没有新的状态机和定时器。没有样本时，代码路径和 rx8g 一样（日志也逐字相同）。

### 日志

- 确认时降级：`fb: m1 degraded (test cue, verified: 1/1 failed [failed], control m2 80 ms; still failing 10s after the first evidence [120 ms, handshake cdn.b.example:443 failed: context deadline exceeded], control m2 80 ms), back in 20s at the earliest (...)`
- 确认时 transient（握手通过）：`fb: m1 transient, not degraded (test cue; passing again 10s after the first evidence [120 ms, handshake cdn.b.example:443 ok]; 0 per-target avoidance(s) taken back)`
- 没有对照通过（Debug）：`fb: m1 test cue, confirm undecidable or no control passed (120 ms, handshake cdn.b.example:443 failed: ...): not degraded`
- 回归轮（Info，每个成员每轮最多一条）：`fb: m1 round on m1 failed: the probe passed (120 ms), the handshake with cdn.b.example:443 did not (context deadline exceeded)`
- 实验室里可以 grep `handshake`。

### 测试（rx_pmtu_test.go）

夹具 `rxPMTUTarget`：真实的 `crypto/tls` 服务端（自签证书），在 TCP 上。坏的时候，服务端每次写只放过前 512 字节，其余丢掉：客户端收到 flight 的开头，之后什么都没有，握手超时（测试里把超时设为 300 ms）。它记录每个 ClientHello 的 SNI 和节点每次拨号的目的地。证据在 cue 之前 70 s 记录：比一分钟的成员线索窗口更早，和实验室一样。

| 测试 | 内容 |
|---|---|
| TestRXPMTUConfirmDegrades | 204 通过、握手失败、对照通过：降级，回避保留，没有 transient；探测顺序 [m1, m2]，一次握手，SNI 是最新的目标，拨号带测速标记 |
| TestRXPMTUConfirmNoControl | 握手失败、对照也失败：不降级、不 transient，`refutedAt` 已设，回避保留 |
| TestRXPMTUConfirmTransientHandshakeOK（反例） | 握手通过：和 rx8g 一样判为 transient |
| TestRXPMTUConfirmNoSample（反例） | 只有裸 IP 证据（带地址的前缀键也不存）、只有一个域名、域名没有样本、没有证据：都不握手，日志和 rx8g 逐字相同 |
| TestRXPMTURegressHeld | 降级后 204 通过但路径仍坏：3 分钟的回归轮都不回来，每轮一次握手；修好后按正常的 5 轮回来 |
| TestRXPMTURegressHandshakeOK（反例） | 握手一直通过：回来的时间、探测次数和"没有证据""只有裸 IP 证据"完全相同 |
| TestRXPMTUSampleFromRelay | 真实接力：ServerHello 竞速记下 `www.example.com:8443`；IP 目标、直接定路（HTTP 首包）不记 |
| TestRXPMTUSampleLifetime | 样本随回避收回、过期、成员消失、淘汰一起删 |
| TestRXPMTUCarryNoSample | 重载：回避延续，样本不延续；新组不握手，判为 transient |

场景测试的夹具：blip（rx_blip_test.go）和 12-10 回放（rx_outage_test.go）用的假 TLS 服务端只回一个固定的 ServerHello，真实的 `crypto/tls` 客户端不接受（`server chose an unconfigured cipher suite`）。所以这两个夹具的握手改成和探测一样，按场景里成员的好坏回答（成员要么整体正常，要么整体黑洞）。改了之后，blip A 8 s / AB 8 s / A 20 s / AB 20 s、flap、12-10 回放的数字和 §13、§14 的表完全相同；握手次数分别是 2、6、6、18、0、3（日志里有）。

红 → 绿：
- 在 d395be2e 上，新测试编译不过（`memberProof` 多了参数）。
- 只加了样本存储、没有改判定时：ConfirmDegrades、ConfirmNoControl、ConfirmTransientHandshakeOK、RegressHeld（第 4 轮就回来了，就是这个缺陷）、RegressHandshakeOK 失败；反例和存储测试通过。
- 加上判定后全部通过。

变异检查（逐一改动、跑测试、按 sha256 恢复）：

| 撤回 | 失败的测试 |
|---|---|
| 确认不握手 | ConfirmDegrades、ConfirmNoControl、ConfirmTransientHandshakeOK（反例 NoSample、Regress* 通过） |
| 回归不握手 | RegressHeld、RegressHandshakeOK（确认相关测试通过） |
| 握了手但判定不用结果 | ConfirmDegrades、ConfirmNoControl |
| 一个域名也握手 | ConfirmNoSample/one domain、SampleLifetime |
| 前缀键也存样本 | ConfirmNoSample/bare-IP |
| 直接定路也记样本 | SampleFromRelay/direct commit |
| 收回时不删样本 | SampleLifetime |
| 淘汰时不删样本 | SampleLifetime |

`go vet` 通过；`go test -race -count=1 ./adapter/outboundgroup/ ./tunnel/...` 全部通过。

### 未验证 / 疑点

- 实验室未跑（由协调方负责）。真实节点（VLESS Reality + Vision）上握手要多久、PMTU 下是不是一定失败，都没有测过。
- **10 分钟后又只看 204**：降级期间没有流量走这个成员，回避不会刷新。最后一条证据过了 10 min 以后，回归又只看 204。PMTU 持续超过约 10 min 时，成员仍会回来、再失败、再验证（这时退避会升级）。没有让失败的握手续期回避：那是新机制。
- **超时 2 s**：健康但慢的成员（204 接近 2×good-delay），握手可能超时，确认时会降级而不是 transient。回归轮要求 204 ≤ good-delay，影响小一些。
- **目标本身封了这个成员**（地理封锁、IP 段封锁）：至少要 2 个域名回避才会握手。但如果最新的那个目标正好被封，确认会降级、回归回不来，直到这条回避过期（最多 10 min）。
- **对照只测 204**，不对对照握手。确认时目标整体不可用（经任何成员都握不了手）会被当成这个成员坏。接力大约 10 s 前刚经救援成员连上过这个目标，所以可能性小，但没有排除。
- 选"最新的"样本：同一时刻的两条回避，谁被选中由 map 顺序决定。不影响正确性。
- `sampleAt` 在握手之前取，`still failing Ns` 不含握手的时间。
- Go 1.24 起，客户端默认的 ClientHello 带 X25519MLKEM768（key share 1216 字节），ClientHello 本身超过 1.2 KB。上行方向的 PMTU 也会让握手失败，结论方向是对的，但这时失败的原因不只是证书 flight。

## 18. 第 2 层卡顿检测，影子模式（rx8h-stall）

### 问题

PMTU 黑洞和代理冻结的症状是：连接已经过了握手，发出新请求后完全没有回应。第 1 层（握手）看不到这类。需要一个只看字节计数的检测器，先只写日志，用真实流量把参数调好，再决定要不要挂动作。

### 设计

- `component/rxstall`：纯逻辑包，不依赖 mihomo 其他部分。`Detector.Step(now, []Sample) []Event`，一次调用是一次扫描；这一次没出现的连接视为已关闭。不是并发安全的，只有一个调用方。
- `tunnel/statistic/rx_stall.go`：每秒 `Manager.Range` 一次，读已有的原子计数器 `UploadTotal/DownloadTotal`，在 `rxMu.RLock` 下复制 Chain 和 Metadata 的 host/port，只取 TCP，交给 `Step`，把事件写日志。只有 `DefaultManager` 启动（manager.go 的 init 里一行）。Read/Write 热路径零改动。
- 离线回放（`replay_test.go`）把录下的 `/connections` 每秒一行喂给同一个 `Step`，所以离线调的参数就是线上跑的。
- 内存：连接状态在连接从扫描里消失时就删；known-slow 表上限 4096，最旧的先淘汰，1 小时过期。
- 目标键（注册域名 / IPv4 /24 / IPv6 /48）与 `rxTargetKey` 规则相同，但不能 import outboundgroup（循环依赖），所以在包里重写了一份，用表格测试固定。

### 规则与参数（`rxstall.Params`，默认值）

- U（TU = 4 s）：连接之前收到过数据（down > 0），之后 up 增长（新请求），up 停止增长 ≥ TU 且 down 完全没增长，报 `unanswered`，每段只报一次，Wait = 现在 − 请求开始。
- 报过 unanswered 之后 down 又增长，报 `late-answer`，并把 host:port 标记为 known-slow（1 小时）。known-slow 的 unanswered 带 KnownSlow=true，不进聚合。
- 等待中的连接消失（等待 ≥ TU）报 `closed-unanswered`。
- 观察事件 `closed-after-short-reply`：请求之后只下载了不到 16 KiB，然后静默 ≥ TU 才消失。不进聚合。
- 聚合：成员键 = Chains 去掉叶子后用 "/" 连接。30 s 窗口内、KnownSlow=false 的 unanswered，按成员键统计不同目标：域名 ≥ 2 或 IP 前缀 ≥ 3，报一次 `aggregate`；窗口完全清空前不再报（rx8k 第六个提交起：报过之后一个窗口内不再报，之后够阈值再报，见 §20）。
- 首次看到的连接，以当时的 up/down 作为基线，不报事件。

### 日志

前缀 `[SmartLite] stall:`。逐连接事件 Info，每分钟最多 30 条，超出的下一分钟开头记一行 `suppressed N events`；known-slow 和 `closed-after-short-reply` 写 Debug。聚合事件 Info：`<成员键> N connections to K targets unanswered (shadow)`。日志只含 host:port、链路、等待时间，不含源地址。`SMARTLITE_STALL=off` 关闭（启动时读一次）。

### 测试

- rxstall：PMTU 类（unanswered + closed-unanswered）、长上传不报、握手阶段不报、首个样本基线、长轮询学习 known-slow 且不进聚合、known-slow 表上限和过期、聚合（2 个域名、同一注册域名不报、3 个 IP、同 /24 不报、按成员分开、窗口过期、报后不重复）、短回复关闭、非 TCP 忽略、状态释放、目标键对照表、Benchmark。
- statistic：假 tracker 驱动采样产生事件（UDP 被忽略、消失时 closed-unanswered）、`SMARTLITE_STALL=off`、启停、限速。
- `TestReplay`：`go test ./component/rxstall -run TestReplay -count=1 -args -trace <jsonl> [-tu 4s] [-window 30s]`。

### 未验证

- 没有在实验室或真实路由器上跑过；没有比较开启前后的 CPU 和 RSS。
- 真实 trace 上的误报（没有对应故障日志的聚合事件）还没有逐条核对；参数没有调过。
- stall-after-handshake（先回响应头后卡住）仍然分辨不出来，只有 `closed-after-short-reply` 这个观察信号。
- 每秒一次的采样分辨率是 1 s，Wait 有 ±1 s 的误差。

## 19. url-test 评分：连续成功后，之前的失败不再计分（rx8i）

### 问题

路由器上（2026-12-11 19:49–20:05）：节点「春川 Tokyo」在一分钟内连续测试失败几次（recheck 和 fallback 探测的样本也进历史），之后每次测试都通过、约 90 ms，但 score ≈ 中位数 + 1000 × 窗口内失败数，约 2000–5000，持续约 15 分钟。而大致隔一次失败一次的 Cloudflare 节点窗口里失败更少，score 反而更低。组每 30 秒在这些不稳的节点间切换，上面的 fallback 组一直是降级状态。url-test 的意思是"用最快的稳定节点"，很久以前的一阵失败不应该比持续的不稳更重。

### 修改

- `rxForgiveRun = 3`。`baseScoreSince`（`baseScore` 是它的包装）从窗口里最新的样本往旧的走，数失败样本，直到凑满连续 3 个成功样本；这一段之前更旧的失败不计。中位数仍然是窗口内全部成功延迟的中位数。例（旧→新）：`FFFFSSSS` 0 次；`SFSSFSFS` 3 次；`SSSFSSSF` 1 次；`FFSS` 2 次（段太短）。
- `score` 里真实流量的失败（`realFails`，failover 记的账）：早于这段成功样本里最旧一条的时间的记账同样不计（`realFailsLocked` 多了 `since` 参数）。没有这样的成功段则和以前一样。
- 没有新配置项、没有新定时器。tolerance、recheck、suspect/committed、failover 不变；`score-window` 为 0 时不变。
- `tunnel/statistic/rx_stall.go`：叶子（`Chain[0]`）是 DIRECT、REJECT、REJECT-DROP、PASS、COMPATIBLE 的连接不采样，它们不走代理，之前污染影子日志。

### 测试

- `rx_forgive_test.go`：`TestRXForgiveCounting`（计数表）、`TestRXForgiveRouterBurst`（F×5 后 S×4：前两个成功不选，第 3 个成功后选 T）、`TestRXForgiveFlakyNodeKeepsItsPenalty`、`TestRXForgiveRealFailures`、`TestRXForgiveNoScoreWindow`。
- `TestStallSkipsBuiltinPolicies`。
- 变异检查：把 `rxForgiveRun` 改成 1000（等于关闭）时前三个正向测试失败、两个反例仍通过；关掉内置策略过滤时 stall 测试失败。

### 未验证

- 没有在路由器上跑；3 这个值来自一次观测，没有在更多 trace 上调。
- 连续 3 个成功意味着最少约 3 × interval（2 分钟间隔下约 6 分钟）才能洗掉一段失败；recheck 和 fallback 探测的成功样本会让它更快。没有实测过这个时间。
- 失败样本和 realFails 的时间比较用的是各自记录的时钟时间，没有处理时钟回拨。

## 20. 第 2 层卡顿检测接上动作（rx8k）

依据：`docs/rx8-layer2-action-design.md` §2.1–2.4、§3、§4、§6（用户 2026-12-11 已拍板）。§2.5（主动断开卡住的连接）起初不在范围内，用户 2026-12-12 同意放进这一版，见下面"降级时断开此刻未回答的连接"。

### 问题

§18 的检测器只写日志。pmtu-vision 下只有它看得到故障（握手、204、url-test 测速都通过），但确认窗口里 204 一通过就走 transient 分支，证据被清空。另外 Codex 指出：聚合键是 `chains[1:]`，扁平 fallback 组的不同叶子成员会合到同一个键上（`[m1, fb]` 和 `[m2, fb]` 都是 `fb`），两个成员各卡一个域名就会被当成一个成员卡了两个域名。

### 修改

1. **聚合的键**（`component/rxstall/detector.go`）
   - 键改成 `Pair{Member, Group}`：链上每一对相邻元素都是一个键。`[leaf, ut, fb, rule]` 产生 (leaf, ut)、(ut, fb)、(fb, rule) 三个键；扁平组 `[m1, fb]` 只有 (m1, fb)。
   - 这样 F 的成员 M 一定是链上紧挨在 F 前面的元素：嵌套组 M = url-test（它的各个节点合在一起），扁平组 M = 叶子（不同叶子分开）。检测器不需要知道哪些组是 rx fallback，回放也不需要组信息；只有接收端知道哪些键有用，其余的键（例如 (leaf, ut)、(fb, rule)）由接收端忽略。
   - 选这个做法的原因：最简单的正确做法。另一种是把"哪些名字是 rx fallback"交给检测器，要在 sink 注册里再传一个判断函数，回放也要配套，代码更多。
   - 代价：一条 unanswered 事件进 len(chains)−1 个窗口（只有非 known-slow 的 unanswered 才进，事件很少）；嵌套链上一次卡顿可能产生多条聚合（debug 日志和回放里会看到）。
   - `AggInfo` 增加 `Group`；`Member` 现在是成员名，不再是 `chains[1:]` 拼接。新增 `Detector.Pending(now)`：各键**此刻仍未回答**的连接的目标键（报过 unanswered、之后没有回包、还开着、主机此刻不是 known-slow），去重、排序；没有就是 nil。先看 pending/emitted 再算目标键：2000 条连接、没有未回答时约 10 µs、0 分配（`BenchmarkPending2000`；`Step` 约 39 µs）。
2. **证据入口**（新文件 `component/rxstall/hub.go`）：`SetSink`、`Deliver`、`Publish`、`Pending(pair)`（返回拷贝）。一把 RWMutex；`Deliver` 取出 sink、放锁之后才调用它，所以持有 hub 的锁时从不去拿 `rxFb.mu`，锁顺序只有 `rxFb.mu → hub.mu`（control 检查在 `rxFb.mu` 内读 `Pending`）。
3. **采样器**（`tunnel/statistic/rx_stall.go`）：act 模式下每次扫描先 `Publish(det.Pending(now))`（为空且上次也为空时不调用），再记日志，再把 `Aggregate`（只有聚合）交给 `Deliver`。shadow 模式只记日志，不 publish、不 deliver。
4. **接收端**（新文件 `adapter/outboundgroup/rx_stall.go`，`init` 里 `rxstall.SetSink`）
   - 按聚合的 Group 在 `tunnel.Proxies()`（当前生效的配置）里找组：必须是 `*Fallback` 且 `rx.st != nil`；成员按名字在 `f.GetProxies(false)` 里找。找不到、不是 rx fallback、不是成员，都不处理。退役的组（`retired`）不处理。
   - 对 (F, M) 的每个 target：做 `memberProof(M, target, "", nil)` 的锁内部分（抽出为 `proveLocked`，语义不变），并调用 `memberCue(M, target, nil)`（≥2 个域名或 ≥3 个目标时升级为验证，沿用原规则）。不直接调 `memberProof`，是因为它每个 target 写一行 Info，而这里要求每个聚合一行。
   - 冷却期内不回避（与 `memberProof` 一致），线索照常（冷却期内线索变成 check，与中继一致）。
   - `memberCue` 原来的 Debug 日志对 `rescuer` 直接调 `Name()`，nil 会 panic；改成 nil 时写 `M stalled for T`。`cue`、`verify`、`controls`、`check` 本来就处理 nil rescuer。
5. **确认门**（`runConfirm`，第三个提交改过，见下面"确认门改为此刻仍未回答"）：`stalls := stalling(M)`，`stillBad := 全部路径失败 || 握手失败 || stalls != nil`。`stalling`：采样器最近一次扫描发布的快照里，(M, F) 此刻仍未回答的连接覆盖 ≥2 个不同目标（域名和 IP 前缀都算）。**已回避的目标也算**：聚合自己的那些连接到确认时还挂着，正是成员仍然坏的证据（pmtu-vision 下它们永远等不到回包）。确认细节里加 `still unanswered on t011.lab, t012.lab`。第五个提交起，stillBad 只因这一项时不当场决定，8 s 后只就这一项再看一次（见下面"只因此刻仍未回答不好时，8 s 后再看一次"）。第九个提交起，成员是 url-test 时只算经它当前节点的连接，降级成员的聚合不算证据（见下面"卡顿证据按成员当前的节点算"）。
6. **control 护栏**（设计 §2.4）：确认时 control 自己（以 control 的名字查 (control, F)）此刻也有 ≥2 个目标的连接未回答，就不算通过的 control（`used = nil`），走原来"没有 control 通过"的分支（`refutedAt`，不降级）。只加在 `runConfirm` 已有的"control 现在仍可用"检查里；`verify` 第一次选 control 时没有加。
7. **全局护栏**（设计 §2.4）：`rxFb.stallAt`（成员名 → 最近一次聚合的时间，超过检测器窗口 30 s 就删）。一个成员的聚合到来时，窗口内已有**另一个**成员的聚合：
   - 按 verify 里 widespread 结论的做法：未在冷却就 `coolStartLocked`（作废进行中的验证和确认），`coolUntil = now + cooldown`；
   - 窗口内有聚合的每个成员，最近一分钟的回避都收回（`unavoidLocked(name, now−memberProofTTL)`）；
   - 这次聚合不回避、不发线索；写一行 Info。
   - 不设 `lastCheck`（没有做过 check），下一条线索可以立刻 check。已经降级的成员不会因此恢复。
8. **续期**（设计 §3，`regressRound`，第二个提交按协调方的决定补全）：
   - 回归轮里经 M 的握手失败时，**同一个握手再经一个 control 做一次**：`controls()` 给出的第一个可作 control 的后位成员（与验证用的是同一个列表：后位、可用、不在同一节点），经它当前的节点（`firstPath`），在同一个探测名额里。
   - control 握手成功：这一轮失败（同以前），`renew` 把样本为 addr 的那条回避的时间重置为现在，样本保留，并记为 M 的"续期目标"（`rxMember.renewed`）。按样本找目标（一个主机只属于一个注册域名），这样 `shakeAddrLocked` 的签名和 §17 的测试不用改。冷却期内不续（与 `memberProof` 一致），这一轮仍算失败。
   - control 握手也失败，或者没有可用的 control：这个目标对所有人都不通（或者拒绝这种握手，参见 Codex 关于 ALPN 的发现），说明不了 M。删掉 M 在这个目标上的 TLS 样本（以后不再用它握手），不续期，这一轮由 204 决定。
   - **1 个域名也继续**：≥2 个域名的门槛（`shakeAddrLocked`）只管"开始握手检查"。`shakeAddrLocked` 返回空时，回归轮改用续期目标的样本（`renewedAddrLocked`：那条回避仍有效且仍有样本）。于是只要握手经 M 失败、经 control 成功，这一个目标就能一直让检查继续下去。确认时（`runConfirm`）不用续期目标，门槛不变。
   - `renewed` 在每次降级（`degradeLocked`）时清空，只在本段降级内有效；成员回来时 `unavoidLocked(badSince)` 收回续过期的回避。不随重载延续。
9. **开关**：`SMARTLITE_STALL`，启动时读一次，去空白、不分大小写：`off` 关闭（没有采样器）；`shadow` 只记日志（rx8j 的行为）；其他任何值（包括空、`on`、`act`、拼错）都是 `act`，默认。启动时记一行 `[SmartLite] stall detector: <mode>`（在 statistic 包 init 时写，log 的 observable 在那之前已经在消费）。

### 日志

- 接收端，每个聚合每个组一行 Info：`[SmartLite] fb: m1 stalled on 2 connections to 2 targets (a.example, b.example), avoiding them`；冷却期内结尾是 `not avoided: widespread problem`。
- 全局护栏：`[SmartLite] fb: m2 stalled on 2 targets 20s after m1 did: widespread problem, no penalty (cooldown 120s, 2 avoidance(s) taken back)`。
- 确认降级：`fb: m1 degraded (failed for 2 targets, verified: 1/1 failed [failed], control m2 80 ms; still failing 10s after the first evidence [120 ms, still unanswered on t011.lab, t012.lab], control m2 80 ms), ...`
- 检测器自己的聚合行改为 `[SmartLite] stall: aggregate M in F: N connections to K targets unanswered (shadow|act)`：shadow 为 Info（同 rx8j），act 为 Debug（动作由接收端以 Info 记录，(leaf, ut) 一类无人处理的键不刷屏）。
- `memberCue` 对 stall 线索写 Debug：`fb: m1 stalled for a.example`。
- 回归轮握手失败，经 control 成功：`fb: m1 round on m1 failed: the probe passed (120 ms), the handshake with cdn.b.example:443 did not (...), through m2 it did: avoidance renewed`（§17 那一行的前半段不变）。
- 经 control 也失败：`fb: m1 round on m1: the handshake with cdn.b.example:443 failed (...), through m2 too (...): inconclusive, its sample dropped`；没有 control 时 `through m2` 换成 `no control`。
- 实验室里可以 grep `stalled on`、`still unanswered on`。

### 测试

| 测试 | 内容 |
|---|---|
| rxstall `TestRXStallFlatGroupMembersDoNotShareAggregate` | Codex 的用例：[node-a, fallback] 卡一个域名、[node-b, fallback] 卡另一个，不聚合 |
| rxstall `TestRXStallNestedMemberAggregates` | [l1, ut, fb, rule] 和 [l2, ut, fb, rule] 各卡一个域名：聚合 (ut, fb) 和 (fb, rule)，没有 (l1, ut)/(l2, ut)；之后经 l1 再卡一个域名：只有 (l1, ut) 新聚合 |
| rxstall `TestRXStallPairs`、`TestRXStallHub` | 相邻对；sink/publish/Pending（拷贝） |
| rxstall `TestRXStallPending` | 嵌套链两个键都列；晚回答和关闭后去掉（同一目标还有别的连接挂着就保留）；known-slow 主机上新挂的请求不列；全关后 nil |
| rxstall `TestRXStallPendingIsCurrent` | 及时回答的请求不列；关掉 known-slow 学习（`SlowHostTTL` 0）后，晚回答的那条也去掉：靠的是"此刻"，不是 known-slow 标记 |
| statistic `TestStallMode` | 开关解析，默认 act |
| statistic `TestStallActDeliversAggregates` | act：只 deliver 聚合（不 deliver unanswered），未回答快照已 publish，聚合行是 Debug |
| statistic `TestStallShadowDeliversNothing` | shadow：不 deliver、不 publish，聚合行 Info |
| statistic `TestStallModeLogged` | 三种模式各记一行 |
| `TestRXStallActsOnFlatMember` | 经 init 注册的 sink：回避两个目标、验证并降级，一行 Info，没有逐目标的 "avoiding it for that target" |
| `TestRXStallResolvesMemberOfLiveRXFallback` | 非聚合事件、url-test 里的节点 (l1, m1)、普通 fallback、不存在的成员、不存在的组都不处理；(m1, fb) 处理（嵌套成员） |
| `TestRXStallTwoMembersWidespread` / `...Apart`（反例） | 20 s 内两个成员：冷却、收回、不验证；31 s：各自处理 |
| `TestRXStallConfirmStillUnanswered` | 真的检测器（`rxStallLab`，在组的时钟上每秒一扫，按采样器的做法 publish、把聚合交给组）：聚合的两条连接到确认时还挂着（已回避的目标）：降级，日志带 `still unanswered on` |
| `TestRXStallConfirmLateAnswered`（反例，实验室 blip-a-8s） | 验证之后又发的请求在黑洞里 unanswered，确认前全部晚回答：不降级（transient）；只剩 1 个目标挂着：也不降级 |
| `TestRXStallControlUnanswered` | control 的两条连接到确认时还挂着：不降级（`refutedAt`）；验证后 unanswered 但确认前晚回答：control 算数，降级 |
| `TestRXStallRenewOnFailedHandshake` | 回归握手失败（经 control 成功）：被握手的 b.example 续期、样本保留，a.example 不动；握手通过：不续期 |
| `TestRXStallRenewKeepsBrokenMemberOut` | rxTwoDomains 之后路径一直坏：a.example 到期后只靠续期的 b.example 继续握手，开始回归后 12 min（证据后 13m10s）仍是降级（以前在 10m50s 回来）；修好后按正常轮数回来 |
| `TestRXStallRegressTargetDownForAll` | 目标经 control 也握手失败：两个样本都删掉、不续期，回来的时间与没有任何证据时完全相同；日志 `inconclusive` |

改动的旧测试：
- `rx_pmtu_test.go` 的 `rxPMTUEnv`：control m2 原来拨号就被拒（`rxRefused`），现在连到自己的一个 TLS 服务端 `tgt.ctl`（默认正常，测试可以让它也坏）。原因：回归握手失败时要经 control 再握一次；m2 拨不通就永远是"不确定"。确认时的测试不经 m2 拨号，不受影响；`TestRXPMTURegressHeld` 照旧通过（经 m2 的握手成功，回避续期，轮次失败）。
- `detector_test.go` 的 `conn()` 默认链从 `[leaf, member, group]` 改为扁平的 `[member, group]`。原因：按相邻对分键后，三元素链会同时聚合 (leaf, member) 和 (member, group)，计数类测试（TwoDomains、IPs、Rearms…）会数到 2。这些测试测的是阈值和窗口，不是分键；分键由 keying_test.go 单独测。`TestAggregateTwoDomains` 的断言从 `Member == "member/group"` 改为 `Member == "member"`、`Group == "group"`。
- statistic `TestStallDisabled`、`TestStallStartStop`：开关参数从 bool 改为模式；启动时多一行模式日志。

红 → 绿：
- 扁平组测试先在旧代码上跑：1 个聚合（期望 0），失败原因就是 Codex 指出的合并。其余新 API 的测试先编译失败。
- outboundgroup 分步实现：只有接收端时，TwoMembersWidespread（m2 被验证）、ConfirmStillStalling（没降级）、ControlStalling（降级了）、RenewOnFailedHandshake（时间没变）四个失败，接收端和反例通过；依次加上护栏、stillStalling、control 检查、续期，每一步正好修好对应的测试。

变异检查（逐一改动、跑测试、按 sha256 恢复）：

| 撤回 | 失败的测试 |
|---|---|
| 确认门去掉 `|| stalls != nil`（第一个提交时） | ConfirmStillStalling |
| 全局护栏（`if false && other != ""`） | TwoMembersWidespread |
| 分键退回 `chains[1:]`（第一个提交时；Window 测试后来删了） | rxstall：FlatGroup…、NestedMember…、Pairs、Window、TwoDomains；statistic：ActDelivers…、ShadowDelivers… |
| 去掉续期（第一个提交时） | RenewOnFailedHandshake |
| 去掉 1 个域名的继续（`renewedAddrLocked` 不用） | RenewKeepsBrokenMemberOut（10m50s 回来） |
| 去掉 control 护栏（经 M 失败就续期、判失败） | RegressTargetDownForAll；RenewKeepsBrokenMemberOut 也失败，但只是日志里 control 名字不对 |
| 不确定时不删样本 | RegressTargetDownForAll |
| 续期时不重置时间（只记续期目标） | RenewKeepsBrokenMemberOut、RenewOnFailedHandshake |
| 去掉 control 卡顿检查（第一个提交时） | ControlStalling |
| 恢复 `rescuer.Name()` 无条件调用 | ActsOnFlatMember（nil pointer panic） |

`gofmt`、`go vet` 通过；`go test -race -count=1 ./component/rxstall ./tunnel/statistic ./adapter/outboundgroup` 全部通过。

### 确认门改为"此刻仍未回答"（第三个提交，实验室 blip-a-8s 回归）

实验室（611cfdff 对 rx8i，成对 186 次）：pmtu-vision 新连接失败中位数 207 对 951，改善；但 blip-a-8s 每次把 甲骨文 降级 3 次（rx8i 是 0）。`rx.log` 里确认时的细节是 `stalls on t012.lab, t021.lab, t022.lab, ws.lab since the verification`：这些是 8 s 黑洞**期间**发出的请求，在 armedAt 之后报了 unanswered，约 6 s 后路通了就晚回答了。"armedAt 以后出现过 unanswered 事件"把已经恢复的卡顿也算成"仍在卡"，概念错了。

改动：
- 判定改成确认那一刻（采样器最近一次扫描）**仍未回答**的连接（第 5、6 条）。晚回答、关闭、known-slow 的都不算；已回避的目标算。
- 检测器去掉 `Window()` 和 `Stall` 类型，hub 去掉 `Stalls`，改为 `Detector.Pending(now)` 和 `rxstall.Pending(pair)`；采样器发布未回答快照（第 1–3 条）。聚合窗口本身不变，回放的聚合数不变。
- outboundgroup 的确认和 control 测试改用真实检测器驱动（`rxStallLab`），不再手工发布事件列表。

红 → 绿：新测试先在旧判定上跑（测试辅助函数里那一行 publish 用当时的 `Window()`，其余测试代码不变）：ConfirmStillUnanswered 没降级（旧判定排除已回避目标）、ConfirmLateAnswered 降级了（就是实验室的回归）、ControlUnanswered 失败；换成 `Pending` 后全部通过。

变异检查：

| 撤回 | 失败的测试 |
|---|---|
| 确认门去掉 `|| stalls != nil` | ConfirmStillUnanswered、ControlUnanswered |
| 去掉 control 检查 | ControlUnanswered |
| "此刻"改成"握手后发过请求"（`!st.hasReq`，不管有没有回答） | PendingIsCurrent |
| 不排除 known-slow | Pending |
| 门槛 2 → 1 | ConfirmLateAnswered（只剩 1 个目标那一例） |

"此刻"变异起初没有被抓到：实验室那种情形里，晚回答同时会把主机标成 known-slow（1 h），known-slow 本来就被排除，所以晚回答的测试分不出是哪一条起作用。加了 `TestRXStallPendingIsCurrent`（及时回答；关掉 known-slow 学习后的晚回答）才把"此刻"单独固定下来。

### 降级时断开此刻未回答的连接（第四个提交，设计 §2.5）

问题：实验室 pmtu-vision（`results/*pmtu-vision-rx8k-p-r2`）里 甲骨文 在 +18 s 降级，但直到故障结束每 30 s 仍有 30–60 个失败，大多是降级之前经 甲骨文 打开的 HTTP/2 和 keep-alive 连接上的请求。降级只让新连接换成员，已经打开的连接继续挂在坏的成员上，直到应用自己超时。

改动：
- **触发只有一个**：rx fallback F 的成员 M 变成降级的那一刻（`degradeNowLocked`，验证里直接降级和确认降级都走这里；原因不限：中继证据、卡顿聚合、测速失败后的验证）。放锁之后，在降级那行 Info 之后调用 `closeUnanswered(M)`。回避、验证、确认挂起、transient、refuted、重载延续（rx_carry 复制状态，不是新的降级）都不断开。
- **断开哪些**：链上含 (M, F) 这一对、并且**此刻仍未回答**的连接，判定与 `Pending` 相同（报过 unanswered、之后没有回包、还开着、主机此刻不是 known-slow）。空闲连接（没发请求）、正在收数据的连接、别的成员的连接都不在其中。快照最多晚一次扫描（1 s），所以关闭时再核对一次：连接的下载计数仍等于那次扫描时的值才关，扫描之后收到过数据的不关。
- **检测器**：`Detector.Pending(now)` 改为返回 `map[Pair]*Waiting`，`Waiting{Targets, Conns}`，`Conn{ID, Target, Down}`（Down 是那次扫描时的下载计数），Conns 按 ID 排序；同一遍循环里顺带记下，不另扫一遍。`rxstall.Pending(pair)` 仍只返回目标（确认门用），接口不变。
- **经 hub 关闭，不直接 import statistic**：outboundgroup 已经经 tunnel 间接依赖 statistic，直接 import 不会成环。仍选择经 hub：(1) "扫描之后没收到数据"要读 tracker 的计数，这属于 statistic；(2) 只有 act 模式的采样器注册 closer（`rxstall.SetCloser(m.rxStallClose)`，停止时清掉），shadow/off 既不 publish 也没有 closer，结构上就不会断开；(3) outboundgroup 的测试不能往 `DefaultManager` 里放假连接（它的真实采样器每秒在扫，会覆盖测试发布的快照），经 hub 可以注入假的 closer。`rxstall.CloseUnanswered(pair)` 在 hub 的读锁下取 closer 和这一对的连接，放锁后逐条调用 closer，返回关闭的条数和这些连接的不同目标（排序）。
- **statistic 的 closer**（`Manager.rxStallClose(id, down)`）：`Get(id)`，下载计数不等于 down 就不关；然后 `LoadAndDelete(id)` 抢到才 `Close()`。所以同一条连接被关两次（嵌套链上两层组一起降级、两个组同时降级）只有一个调用方真正关它、计数一次；第二次 `Get` 找不到。`Close()` 是 mihomo 自己的 tracker 关闭路径（与面板上"断开连接"相同）；rx 的中继和 failover 连接 Close 时先置 closed，之后的读错误不记为成员的失败。
- 日志（Info，每次降级最多一行，没断开任何连接就不写）：`[SmartLite] fb: closed 2 unanswered connection(s) through m1 (t011.lab, t012.lab)`，目标最多列 5 个，多了以 `, …` 结尾。

测试：

| 测试 | 内容 |
|---|---|
| rxstall `TestRXStallPendingConns` | Conns 按 ID、带目标和扫描时的下载计数；空闲、收数据中的不列；嵌套链两个键都列；晚回答后去掉 |
| rxstall `TestRXStallHubClose` | 没有 closer 不关；只关这一对的；closer 不关的（已关、扫描后收到数据）不计；目标去重排序；第二次 0；没有快照 0 |
| statistic `TestStallActClosesUnanswered` | act：经 manager 关掉 (node, fb) 的两条未回答；另一成员的、空闲的、扫描后收到数据的不关；第二次 0，每条只 Close 一次 |
| statistic `TestStallShadowClosesNothing` | shadow、off 不注册 closer（hub 里有快照也不关）；act 停止后 closer 清掉 |
| statistic `TestStallCloseClaimsOnce` | Close 还没把它移出 manager 的那一刻两个调用方：只关一次 |
| `TestRXStallDegradeClosesUnanswered` | 真检测器（`rxStallLab`）+ 假 closer：聚合 → 回避、验证、确认挂起时一条都不关；确认降级后恰好关 m1 的 t011、t012，不关 m2（control）的 t031、m1 收数据中的 t021、m1 空闲的 t023；一行 Info；下一次扫描后快照里没有了 |
| `TestRXStallDegradeAtVerifyCloses` | 没有确认门、验证时直接降级：同样关 |
| `TestRXStallDegradeOtherCauseCloses` | 不是卡顿证据，而是测速失败的线索导致降级：同样关此刻未回答的 |
| `TestRXStallNoDegradeClosesNothing`（反例） | control 自己卡（refuted）：m1 的连接仍挂着，不关；一个目标晚回答、只剩一个目标（transient）：t011 仍挂着，不关 |
| `TestRXStallShadowDegradeClosesNothing`（反例） | 没有 closer、没有快照：降级，不关，没有 closed 那一行 |
| `TestRXStallClosedTargetsCapped` | 目标列表最多 5 个 |

`rxStallLab` 加了两个字段（`flowing`：每次扫描都收到数据的主机；`closed`：假 closer 关掉的，之后的扫描里消失），原有测试不用它们，不受影响。

红 → 绿：rxstall 的新测试先编译失败（没有 `Waiting`/`CloseUnanswered`）；statistic 的 act 测试在没有注册 closer 时失败（关了 0 条）；outboundgroup 的三个正向测试在降级不调用 `closeUnanswered` 时失败（关了 0 条、没有日志），反例此时通过；接上后全部通过。

变异检查（逐一改动、跑测试、按 sha256 恢复）：

| 变异 | 失败的测试 |
|---|---|
| 回避时也断开（`stalled` 里调用 `closeUnanswered`） | DegradeClosesUnanswered（确认前就关了）、NoDegradeClosesNothing |
| 确认不论结果都断开（`runConfirm` 的 switch 前 defer） | NoDegradeClosesNothing |
| 去掉按对过滤（hub 关快照里所有对的连接） | DegradeClosesUnanswered、DegradeAtVerifyCloses；rxstall HubClose |
| 去掉"此刻未回答"过滤（`Pending` 列出所有连接） | DegradeClosesUnanswered、DegradeAtVerifyCloses、DegradeOtherCauseCloses |
| closer 不核对扫描后的下载计数 | statistic ActClosesUnanswered |
| shadow 也注册 closer | statistic ShadowClosesNothing |
| closer 不先 `LoadAndDelete` | statistic CloseClaimsOnce（顺序调用时 Close 自己会移出 manager，抓不到；加了这个测试才抓到） |

开销：`BenchmarkPending2000`，2000 条连接、没有未回答：约 10.6 µs、0 分配（改前 10.5 µs）；20 条未回答：17.3 µs、64 次分配、8.4 KB（改前 15.5 µs、44 次、2.8 KB）。`Step` 约 38 µs，不变。只有有未回答时才多分配。

复杂度：生产代码净增约 81 行（不计注释和空行：新增 91，删除 10）。

未验证 / 疑点：
- 没有在实验室跑：关掉以后应用是否马上重试、重试是否走到下一个成员、pmtu-vision 降级后的失败数下降多少，都要实验室验证。
- 关掉的是此刻未回答的连接，同一连接上其他已经完成的流（HTTP/2 多路复用）一起断。按设计，未回答本身就说明这条连接已经坏了。
- 扫描后到关闭之间只核对下载计数；核对和 `Close()` 之间极短的窗口里到达的数据无法排除。
- 降级发生在快照之后、成员上新发的请求还没到 TU 的，不在快照里，不会被关（它们按原来的方式等应用超时）。
- closer 在降级的 goroutine 上同步执行（验证 worker 或确认），`Close()` 慢会拖慢它；没测过。

### 只因"此刻仍未回答"不好时，8 s 后再看一次（第五个提交，实验室 blip-a-8s）

问题：实验室 1df2e67d（`results/*blip-a-8s-rx8k2-p-r2/rx.log`）：8 s 黑洞，+10 s 的确认里 `still unanswered on t009.lab, t029.lab`，把 甲骨文 降级了。这时路已经通了 2 s，那些请求还在等 TCP 重传退避，之后不久就回答了。加上降级时断开以后，这样的误降级还会把马上就要恢复的连接断掉。

改动（`runConfirm`，`rxStallRecheck = 8 s`，约一次翻倍的 RTO）：
- 确认时 stillBad **只**因为卡顿这一项（探测有路径通过、握手没失败、control 可用、可判定）时，这次不决定：确认保持挂起（成员仍是 suspect，挂着的线索仍挂着），`c.at = now + 8 s`，重新设定时器，把这次的探测和握手结果、control 及其结果记在 `c.re`（`rxStallRe`）。Info：`fb: m1 passing again [120 ms] but still unanswered on t011.lab, t012.lab: decided again in 8s`。
- 8 s 后再跑一次 `runConfirm`：不再测探测、握手和 control，只重新看卡顿这一项（同一个判定：此刻仍未回答、≥2 个不同目标）。之后走原来的加锁部分：成员仍是这次确认的（`ms.confirm == c`）、gen、retired、ctx、冷却代次照常检查；control 仍可用、没降级、没在验证、**此刻自己也不卡**的检查也照常做。仍卡：降级（降级时断开照常）；不卡了：和卡顿这一项本来就是 false 完全一样，走原来的 switch（transient，或"passing again but ..."）。
- 只再看一次（`c.re` 不为空时不再挂起）。探测或握手失败、或所有路径都失败的确认，和以前一样立刻决定。
- 等待期间冷却开始（`coolStartLocked` 清掉挂起的确认），这次确认就作废，和其他挂起的确认一样。

代价：pmtu-vision 这类确实一直卡的情形，降级晚 8 s（确认 +10 s → +18 s），断开也晚 8 s。

测试：

| 测试 | 内容 |
|---|---|
| `TestRXStallConfirmStillUnanswered`（改） | 确认时只因卡顿：不降级、确认挂起、suspect、`c.at` 和定时器都是 +8 s、一行 `decided again in 8s`；8 s 后仍卡：降级，`degradedAt` = 确认时间 + 8 s，细节 `still failing 18s after the first evidence` |
| `TestRXStallRecheckBlip`（实验室 blip-a-8s） | 确认时两条仍挂着，8 s 内回答：不降级，transient |
| `TestRXStallRecheckControlUnanswered` | 8 s 内 control m2 自己两条未回答：不降级（refuted） |
| `TestRXStallRecheckDroppedByCooldown` | 等待中冷却开始：确认作废，不降级 |
| `TestRXStallRecheckOnlyForStallAlone`（反例） | 握手失败 + 卡顿、探测失败 + 卡顿：和以前一样当场降级，没有 `decided again` |
| `TestRXStallControlUnanswered`（改） | control 晚回答的那一例：再看一次后降级 |
| `TestRXStallDegradeClosesUnanswered`（改） | 第一次确认后仍一条不关；8 s 后降级才关 |

`rxStallLabConfirm` 多返回一个 lab，测试在等待的 8 s 里继续逐秒扫描。

红 → 绿：只加常量、不改 `runConfirm` 时，StillUnanswered、RecheckBlip、RecheckControlUnanswered、RecheckDroppedByCooldown、DegradeClosesUnanswered 失败（都在第一次确认就降级了）；实现后全部通过。

变异检查：

| 变异 | 失败的测试 |
|---|---|
| 去掉再看一次（条件前加 `false &&`） | RecheckBlip、ConfirmStillUnanswered、RecheckControlUnanswered、RecheckDroppedByCooldown、DegradeClosesUnanswered |
| 再看时沿用第一次的卡顿结论 | RecheckBlip |
| 再看时不查 control 是否在卡 | RecheckControlUnanswered |
| 不等 8 s（`c.at = now`） | ConfirmStillUnanswered（`c.at`） |
| 不重新设定时器 | ConfirmStillUnanswered（`confirmAt`） |
| 握手失败时也再看 | RecheckOnlyForStallAlone |
| 所有路径失败时也再看 | RecheckOnlyForStallAlone |

"握手失败时也再看"起初没被抓到（没有测试同时有握手失败和卡顿），加了 `TestRXStallRecheckOnlyForStallAlone`。测试里时钟是虚拟的、定时器不会自己触发，所以"等 8 s"和"重新设定时器"靠断言 `c.at` 和 `confirmAt` 固定。

复杂度：生产代码净增约 30 行（不计注释和空行：新增 66，删除 36；大部分是测量那一段挪进 `else` 后的缩进变化）。

未验证 / 疑点：
- 8 s 来自协调方的估计（短中断之后一次翻倍的 RTO），没有在实验室测过 blip 之后请求要多久才回答；更长的中断（RTO 已经翻了几次）8 s 可能不够，仍会误降级。
- 再看时用的是 8 s 前的探测、握手和 control 结果；这 8 s 里探测变坏不会被这一次看到（按协调方的要求保持简单），之后的证据会再触发验证。
- 等待期间成员一直是 suspect，新连接先避开它，和确认窗口一样；对真正的 blip 这多了最多 8 s 的回避。
- 重载时挂起的确认不延续（rx_carry 原有规则），再看一次也一样丢掉。

### 持续卡顿再聚合、卡顿证据不被通过的验证吞掉、降级期间继续断开（第六至八个提交，实验室 pmtu-vision rx8k3）

实验室（e81a3c8b 对 rx8i，成对各 12 次，`results/*pmtu-vision-rx8k3-p-r*`）：新连接失败中位数 394 对 592，离散很大（41–1108）。

r11（CDN 组，t0 = 18:09:07），对照 rx.log 和代码：
- 18:09:13 内层 url-test 测试失败 → CDN 验证 甲骨文；18:09:15 "is back"：验证的 204 通过（小包能过），走 `verify` 的驳回分支（只有 Debug，所以没有 Info 行），`refutedAt` = 18:09:15。
- 18:09:17 聚合 `甲骨文 stalled on 2 connections to 2 targets (t002.lab, t022.lab), avoiding them` → `memberCue` ×2 → 2 个域名 → `cue`。`cue` 在再验证静默期（`rxReverifyQuiet` 60 s，自 `refutedAt` 起；改前 `rx_degrade.go:422`）里直接返回，不写日志。**线索就丢在这里**：不是冷却（没有 widespread 行），也不是 `verifying`（验证在 18:09:15 已经结束）。
- 之后 2 分钟没有新的聚合：`fired[pair]` 只在窗口完全清空时才清，持续的卡顿每隔几秒就有新的 unanswered 进窗口，窗口一直不空。
- 18:11:10 一次普通测试失败才验证成功 → 18:11:23 降级 → 断开 329 条，之后每 30 s 的失败从约 180 降到约 5。

r3：+21 s 就降级，降级时只断开 6 条，但直到故障结束每 30 s 仍有约 30 个失败：降级那一刻空闲或已经回答的连接（降级前打开的 HTTP/2、keep-alive）下一次请求才挂住，而断开只在降级那一刻做一次。

改动：

1. **再聚合**（`component/rxstall/detector.go`，第六个提交）：`fired` 从 bool 改为聚合的时间。一个键聚合后一个 Window（30 s）内不再报，之后窗口里又够阈值就再报。再报只数上次报之后的事件：上次报时窗口里的事件到那时都满了 Window，已被 `expireAgg` 清掉（两处用同一个 `>= Window` 边界）。窗口清空时仍删掉 `fired`（内存）。持续卡顿于是每 30 s 聚合一次。
2. **卡顿证据不被通过的验证吞掉**（`adapter/outboundgroup/rx_degrade.go`，第七个提交）。规则只有一条：**此刻在卡（`stalling`：此刻仍未回答的连接覆盖 ≥2 个目标，与确认门同一判定）等于一次失败的测量**。它用在引用"之前那次测量通过了"的两个地方：
   - `verify`：`confirmed = 路径全部失败 || stalling != nil`。之后照常找 control，按确认门挂起确认（确认时卡顿单项照常 8 s 后再看一次）。细节里加 `unanswered on t002.lab, t022.lab`。没有 control 通过时照常是 widespread 冷却或 "no later member"。
   - `cue` 的静默期：静默期只挡驳回时已经权衡过的证据。驳回时（`verify` 的驳回分支、`runConfirm` 的 default 分支：没有 control 通过或不可判定）记下 `refutedStalls`（那时成员是否在卡）。静默期内，驳回时没在卡、现在在卡，线索照常开始验证；其余情况仍被挡住。

   为什么两处都要改（协调方给的两个选项，单独哪一个都救不了 r11）：
   - 只改 `verify`：18:09:13 那次验证结束时 (甲骨文, CDN) 只有 t002 一个目标未回答（t022 到 18:09:17 才满 TU），驳回是对的；18:09:17 的线索仍被静默期吞掉。加上第 1 条，下一个能通过的聚合要等静默期结束（约 18:10:17），比实验室的 18:11:10 早，但白等一分钟。
   - 只让聚合绕过静默期：绕过后开始的验证 204 照样通过，再驳回一次，又是 60 s 静默。
   - 不用"聚合一律绕过静默期"：驳回时就已经在卡的成员（没有 control 可比、不可判定、或确认时 control 自己也在卡，即 §2.4 的 control 护栏），每来一次聚合（现在 30 s 一次）就重新验证一次，每次一行 Info，还会绕开 control 护栏的结论。`refutedStalls` 只放行驳回之后才出现的卡顿。

   不变：冷却（`cue` 里在静默期之前判断，冷却中只做 check）、全局护栏（30 s 内两个成员各自聚合，在 `stalled` 里、`memberCue` 之前）、control 护栏（确认时 control 自己在卡不算通过），都没有改；`verify` 第一次选 control 时仍不查 control 是否在卡（与以前相同）。`cue` 在 `rxFb.mu` 内读 `rxstall.Pending`，锁顺序仍只有 `rxFb.mu → hub.mu`。
3. **降级期间继续断开**（第八个提交）：
   - hub 增加 `SetSwept(f)`：`Publish` 存好快照、放锁之后，快照不为空就调用 `f(w)`（在采样器的 goroutine 上，不持有 hub 的锁，f 里可以调 `Pending`、`CloseUnanswered`）。只有 act 模式的采样器 publish，shadow/off 结构上不会调用。
   - 接收端 `rxStallSwept`（`init` 里注册）：快照里的每一对 (M, F) 按与 sink 相同的方式解析（抽成 `rxStallMember`，sink 也改用它）：F 是当前配置里的 rx fallback，M 是它的成员。然后 `closeDegraded(M)`：M 在 F 里是 degraded、组没有退役，才 `CloseUnanswered((M, F))`。判定和"扫描后收到过数据就不关"的核对与降级那一刻完全相同（同一个 closer）。M 回来（不再是 degraded）就不再断开。
   - 日志：每组每分钟最多一行 Info：`[SmartLite] fb: closed 1 more unanswered connection(s) through m1 while degraded (t023.lab)`，一分钟内的其他次写 Debug（同样内容）。降级那一刻的那一行不变。
   - 开销：只在快照不为空时调用；每对一次 `tunnel.Proxies()` 查找，是 rx fallback 的再加 `GetProxies(false)` 和两次加锁。

测试：

| 测试 | 内容 |
|---|---|
| rxstall `TestRXStallContinuousStallRefires` | 每 2 s 一个新请求、两个域名轮流、一直没有回答，70 s：在 7、37、67 s 聚合，间隔正好 30 s |
| rxstall `TestRXStallRefireNeedsNewEvidence`（反例） | 报过之后 25 s 内（旧的两个还挂着、又多一个目标）不报；满一个窗口后窗口里只剩新的一个目标，也不报 |
| `TestRXStallCueAfterPassingVerification`（r11） | m1 的 204 一直通过；t002 一个目标挂着时测试失败的线索验证 m1：驳回；2 s 后 t022 也满 TU，聚合：立刻验证（`unanswered on t002.lab, t022.lab`，control m2），确认挂起 → 卡顿单项再看 → 降级 |
| `TestRXStallQuietHoldsWithoutStall`（反例） | 驳回后静默期内，只有一个目标挂着：线索不验证 |
| `TestRXStallQuietHoldsWhenRefutedStalling`（反例） | m2（最后一个成员）两个目标挂着被验证：在卡算失败，但 "no later member to compare with"，驳回；仍在卡，静默期内线索不验证 |
| `TestRXStallQuietHoldsAfterControlStalled`（反例，control 护栏） | 确认时 control m2 自己在卡被驳回；m1 仍在卡，静默期内线索不验证 |
| rxstall `TestRXStallHubSwept` | 非空快照放锁后交给 swept（里面能读 Pending、能关）；空快照不交；没有 swept 不调用 |
| statistic `TestStallSweptActOnly` | act 的采样器把 (node, fb) 交给 swept；shadow 一次都不交 |
| `TestRXStallKeepsClosingWhileDegraded`（r3） | 验证时降级（断开 t011、t012）；之后空闲的 t023 发请求，满 TU 前不关、满 TU 那次扫描关掉；收数据中的 t021、m2 的 t031 不关；一行 Info；一分钟内再关 t024 写 Debug；一分钟后 t025 又是 Info |
| `TestRXStallNoCloseAfterReturn`（反例） | 回归后 m1 上新挂住的 t023 不关 |
| `TestRXStallNoCloseUnlessDegraded`（反例） | 回避了、确认挂起（suspect），两条挂着：扫描不关 |

改动的旧测试：`TestRXStallConfirmStillUnanswered` 期望的降级日志里，验证细节多了 `unanswered on t011.lab, t012.lab`（验证时这两条已经挂着）。

红 → 绿：
- 第 1 条：`ContinuousStallRefires` 在旧代码上只聚合一次（`fires at [7]`）。
- 第 2 条：`CueAfterPassingVerification` 在旧代码上失败于 "the aggregate inside the quiet started no verification"，就是 r11 的路径；`QuietHoldsWhenRefutedStalling` 在旧代码上没有 "no later member" 那一行（204 通过即驳回）。另外两个反例在旧代码上也通过，它们固定的是"不要放得太宽"。
- 第 3 条：新 API 先编译失败；接收端不注册 swept（变异 3a）时 `KeepsClosingWhileDegraded` 失败。

变异检查（逐一改动、跑测试、按 sha256 恢复）：

| 变异 | 失败的测试 |
|---|---|
| 1a `fired` 永不过期（窗口清空前不再报，即旧行为） | ContinuousStallRefires |
| 1b `fired` 半个窗口就过期 | ContinuousStallRefires、RefireNeedsNewEvidence |
| 1c 不记 `fired` | TwoDomains、IPs、NestedMemberAggregates、ContinuousStallRefires、RefireNeedsNewEvidence |
| 2a `verify` 不看卡顿 | CueAfterPassingVerification、QuietHoldsWhenRefutedStalling |
| 2b 静默期照旧挡住在卡的成员 | CueAfterPassingVerification |
| 2c 没有静默期 | QuietHoldsWithoutStall、QuietHoldsWhenRefutedStalling |
| 2d 不看 `refutedStalls` | QuietHoldsWhenRefutedStalling |
| 2e `verify` 驳回时不记 `refutedStalls` | QuietHoldsWhenRefutedStalling |
| 2f 确认驳回时不记 `refutedStalls` | QuietHoldsAfterControlStalled |
| 3a 接收端不注册 swept | KeepsClosingWhileDegraded |
| 3b 不检查 degraded | NoCloseAfterReturn、NoCloseUnlessDegraded |
| 3c 每次都写 Info | KeepsClosingWhileDegraded |
| 3d 空快照也交给 swept | HubSwept |
| 3e shadow 也 publish | statistic ShadowDeliversNothing、SweptActOnly |
| 3f 持有 hub 的锁调用 swept | HubSwept（死锁，15 s 超时） |

`2f` 起初没有测试抓到，加了 `QuietHoldsAfterControlStalled`；`1b` 起初只有 ContinuousStallRefires 抓到（RefireNeedsNewEvidence 的中间扫描没检查事件），补上检查后两个都抓到。

复杂度：生产代码（不计注释和空行）第 1 条 +5 −5 净 0；第 2 条 +10 −4 净 6；第 3 条 +64 −12 净 52（其中 sink 改用 `rxStallMember`，自身变短）。合计净 58。

未验证 / 疑点：
- 都没有在实验室跑。对 r11 的预期（按代码推算，不是测量）：18:09:17 聚合 → 立即验证（在卡）→ 约 18:09:27 确认，卡顿单项 → 约 18:09:35 再看 → 降级，比实验室的 18:11:23 早约 1 分 50 秒。前提是 control（低倍率）那时通过，且 30 s 内没有别的成员在 CDN 里也聚合（全局护栏）。
- 第 1 条之后，降级期间经 M 的连接若继续在 ≥2 个目标上新挂住，每 30 s 一次聚合，线索对已降级成员只做"重置回归计数"（原有规则），所以成员会多留在降级状态；这符合"仍坏"的含义，但会增加回归前的等待。也每 30 s 多一行接收端 Info。
- 降级期间断开没有门槛（与降级那一刻相同）：第一次出现、没学成 known-slow 的长轮询主机，经降级成员，满 TU 就会被断开。降级成员原则上不接新连接，所以主要影响降级前打开的连接；若组里其余成员都不可用、新连接仍走 M，这些新连接卡住 TU 后也会被断开。没有测过这种情形。
- swept 在采样器 goroutine 上同步执行 `Close()`，慢的 Close 会拖慢那次扫描；没测。
- 一个成员在两个 rx fallback 里时，各组按自己的 (M, F) 判断、断开；只在单组上测了。
- `refutedStalls` 和 `closedLogAt` 不随重载延续（`refutedAt` 本来也不延续）。

### 卡顿证据按成员当前的节点算；降级期间的聚合不算证据（第九个提交，实验室 rx8k4）

实验室（187c5ac6 对 rx8i，成对，`results/*-rx8k4-p-r*/rx.log`）：pmtu-vision 新连接失败中位数 48 对 558，pmtu-blackhole 0 对 104，改善。两处回归：

1. **one-node-bad、proxy-freeze**：url-test 甲骨文 里一个节点坏了（或冻住），url-test 已经换到好的节点；rx8i 从不降级 甲骨文，rx8k 每次都在 CDN 和 流媒体 里把它降级（两版新连接失败都是 0）。`one-node-bad-rx8k4-p-r1`：19:18:44 甲骨文 从 甲骨文-3 换到 甲骨文-4；19:18:46 `CDN: 甲骨文 stalled on 3 connections …`，这些 unanswered 的链全是 `甲骨文-3/甲骨文/CDN`，即旧节点上还开着的连接；验证 `0/2 failed [515 ms, 522 ms, unanswered on t003.lab, …]`：经当前节点的探测通过，却被旧节点上挂着的连接推翻；19:19:05 降级。fallback 表达的是用户的优先顺序：只在成员整体坏了时才离开它；url-test 有健康的节点、而且已经在用它，就不算坏。
2. **blip-a-20s 回来要 154 s**（rx8i 通过）：`blip-a-20s-rx8k4-p-r1`：19:04:04 降级 甲骨文；19:04:26 `stalled on 15 connections …`、19:06:33 又一次聚合，都在降级期间，经 `memberCue → cue` 的降级分支把 `lastBad` 推到当时、清掉回归计数；19:10:25 `recovered (… bad 318s, hold 300s …)`。这些是降级之前打开的连接（keep-alive、HTTP/2）上后来挂住的请求，降级期间的断开本来就在关它们。

改动：

1. **当前节点**（`rx_stall.go` 的 `stallLeaf`）：成员是组（url-test 等）时，卡顿证据只算链首（`chains[0]`，叶子）是它**当前节点**的连接。当前节点 = `firstPath(M).leaf`，即验证、确认、control 已经在用的"成员下一条连接会走的节点"：rx url-test 是 `rxFirstLeaf` → `u.fast(false)`，与新连接拨号读的是同一个选择（同一个 singledo，10 s 缓存）；其他组是 `rxUnwrapLeaf`。**在做决定的那一刻读**：聚合到达时（`stalled`），以及每次调用 `stalling` 时。成员是节点（扁平组）时不变：它的所有连接都算（`stallLeaf` 返回 ""）；组给不出当前节点（nil）时也按 "" 处理。
   - `firstPath` 可能让 url-test 重新选择（拿 url-test 自己的锁），所以不在 `rxFb.mu` 内调用：`cue` 在加锁前算好"此刻在卡"（静默期规则用），`runConfirm` 在加锁前算好 control 是否在卡（以前这两处在锁内读 hub）。锁顺序不变。
2. **聚合带上每个请求的叶子**（`component/rxstall/detector.go`）：`AggInfo` 增加 `Events []AggConn{ID, Target, Leaf, IP}`（窗口里的 unanswered 请求，旧的在前）。`AggInfo.Through(leaf, p)` 只留经这个叶子的请求，按检测器自己的门槛（≥2 个域名或 ≥3 个 IP 前缀）重新算，不够就是 nil；检测器发聚合也改用同一个 `countAgg`，所以两边门槛一致。接收端：组成员的聚合先 `Through(当前节点)`：nil 就丢掉，只写 Debug；够就用过滤后的聚合照旧处理（回避、线索、全局护栏，Info 行里的连接数和目标也只算当前节点的）。经旧节点的目标不回避、不发线索。
3. **此刻仍未回答**：`Conn` 增加 `Leaf`（`chains[0]`，与 ID、Target 在同一遍循环里记下，不另扫）。hub 增加 `PendingVia(pair, leaf)`（leaf 为 "" 时与 `Pending` 相同）。`stalling(M)` 改为 `PendingVia((M, F), stallLeaf(M))`，门槛仍是 ≥2 个不同目标。它用在：验证、确认、8 s 再看、control 护栏、静默期规则（`refutedStalls` 记的也是过滤后的结论）。
4. **断开不过滤**：降级那一刻和降级期间的断开仍是 (M, F) 上所有此刻未回答的连接，不论叶子（`CloseUnanswered`、swept 都没改）：成员已经降级，这些连接反正已经坏了。
5. **降级期间的聚合不算证据**（`stalled`）：M 在 F 里已经是 degraded 时，(M, F) 的聚合：不回避、不发线索（所以不推 `lastBad`、不清回归计数，hold 和退避与没有这次聚合时相同）、也不记入全局护栏的 `stallAt`；只写 Debug。断开照常由每次扫描的 swept 做，与聚合无关。

pmtu-vision 不受影响：那里每个节点都坏，当前节点上的连接同样挂住，过滤后仍够门槛（`TestRXStallCurrentNodeStalls`）。

日志（都是 Debug）：
- `fb: m1 stalled on 4 connections to 4 targets (t001.lab, t002.lab, t003.lab, t021.lab), too few through its node l2 now: not evidence`
- `fb: m1 stalled on 2 connections to 2 targets (t013.lab, t014.lab) while degraded: not evidence`

测试（`rx_stall_leaf_test.go`、rxstall `leaf_test.go`）：

| 测试 | 内容 |
|---|---|
| rxstall `TestRXStallAggregateThrough` | 聚合的 Events 带叶子；`Through` 只留一个叶子的请求，按域名 2 / IP 前缀 3 的门槛重算；不够、没有请求、别的叶子都是 nil |
| rxstall `TestRXStallPendingVia` | 按叶子列目标（两条连接一个目标算一个）；"" 同 `Pending`；扁平组的叶子就是成员；返回拷贝 |
| `TestRXStallOldNodeNotEvidence`（one-node-bad） | url-test m1 已从 l1 换到 l2；经 l1 三个目标、经 l2 一个目标挂着：聚合丢掉（Debug），不回避、不验证；另一条线索的验证：l2 通过、m1 不算在卡，驳回（`refutedStalls` false）；静默期挡住下一条线索 |
| `TestRXStallCurrentNodeStalls`（pmtu-vision 经 url-test） | 经 l2（当前）两个目标、经 l1 一个目标挂着，探测全通过：只回避 l2 的两个目标；验证在卡 → 确认 → 卡顿单项 8 s 后再看 → 降级；断开三条（含 l1 的） |
| `TestRXStallNodeChangedByConfirm` | 经 l2 卡、验证、确认挂起；确认前 url-test 换到 l1：l2 上仍挂着的不算，transient，不再看 |
| `TestRXStallControlOldNodeCounts` | control m2 是 url-test，经它离开的节点 k1 挂着两个目标，经当前的 k2 通过：仍是通过的 control，m1 降级 |
| `TestRXStallDegradedAggregateNotEvidence`（blip-a-20s） | m1 降级、一轮回归通过后，降级前打开的两条连接挂住：被断开；同一流程跑两次，一次把聚合交给组、一次不交：回避数、`lastBad`、`badSince`、回归计数相同，回来的时间相同（56 s）；一行 Debug |
| `TestRXStallDegradedAggregateNoGuard` | 降级成员的聚合不记入全局护栏：10 s 后另一个成员的聚合按它自己的证据处理（回避、验证），不冷却 |

改动的旧测试：
- `TestRXStallResolvesMemberOfLiveRXFallback`：交给 url-test 成员 m1 的聚合原来没有请求明细，现在过滤后为空会被丢掉；改用 `rxStallAggVia`（请求经 m1 当前的节点 l1）。
- rxstall `TestRXStallNestedMemberAggregates`、`TestRXStallPendingConns`，statistic `TestStallActDeliversAggregates`：整结构比较，加上新字段（`Events`、`Leaf`）；statistic 的那个同时断言经真实 tracker 的链，叶子是链首 `node`。

红 → 绿：先做不改行为的重构（`stalling` 改收成员、两处移到锁外，仍不过滤），新测试在它上面跑：OldNodeNotEvidence（回避 4 个、验证确认挂起）、CurrentNodeStalls（回避了 t011）、NodeChangedByConfirm（确认挂起再看）、DegradedAggregateNotEvidence（交给组的那次：回避 2 → 4、`lastBad` 后移 25 s、回归计数 1 → 0、回来 56 s → 96 s；不交的那次全部通过）、DegradedAggregateNoGuard（冷却，m2 不验证）失败；ControlOldNodeCounts 在这一步之后才写，由变异 M5 证明它能抓到。加上过滤和降级检查后全部通过。

变异检查（在工作树的拷贝里逐一改动，跑 rxstall、statistic 全部和 outboundgroup 的 `TestRXStall*`，改回）：

| 变异 | 失败的测试 |
|---|---|
| M1 聚合不按叶子过滤 | OldNodeNotEvidence、CurrentNodeStalls |
| M2 `stalling` 不按叶子过滤 | OldNodeNotEvidence、CurrentNodeStalls、NodeChangedByConfirm、ControlOldNodeCounts |
| M3 节点成员也过滤 | ActsOnFlatMember、TwoMembersWidespread、TwoMembersApart、RecheckOnlyForStallAlone、DegradedAggregateNoGuard（这些测试交给节点成员的聚合没有请求明细；真实流量里节点成员的链首就是它自己，过滤不改变结果） |
| M4 只有静默期规则不过滤 | OldNodeNotEvidence |
| M5 只有 control 护栏不过滤 | ControlOldNodeCounts |
| M6 只有验证不过滤 | OldNodeNotEvidence |
| M7 只有确认和再看不过滤 | CurrentNodeStalls、NodeChangedByConfirm |
| M8 确认用验证时的节点，不用此刻的 | NodeChangedByConfirm |
| M9 去掉降级检查 | DegradedAggregateNotEvidence、DegradedAggregateNoGuard |
| M10 降级成员的聚合仍记入 `stallAt` | DegradedAggregateNoGuard |
| M11 `Pending` 的 Conn 不带叶子 | rxstall PendingConns、PendingVia；CurrentNodeStalls、NodeChangedByConfirm |
| M12 窗口里的叶子取链尾 | rxstall NestedMemberAggregates、AggregateThrough；statistic ActDeliversAggregates；CurrentNodeStalls、NodeChangedByConfirm |
| M13 `Through` 不看叶子 | rxstall AggregateThrough；OldNodeNotEvidence、CurrentNodeStalls |
| M14 `countAgg` 只看域名 | rxstall AggregateIPs、AggregateThrough |
| M15 `PendingVia` 不看叶子 | rxstall PendingVia；OldNodeNotEvidence、CurrentNodeStalls、NodeChangedByConfirm、ControlOldNodeCounts |

`gofmt`、`go vet` 通过；`go test -race -count=1 ./component/rxstall ./tunnel/statistic ./adapter/outboundgroup` 全部通过。

复杂度：生产代码（不计注释和空行）新增 93、删除 38，净增 55；其中约 20 行是把检测器的计数挪进 `countAgg`。

回放：两份冻结 trace（`/tmp/rx8k-mut/ws-frozen.jsonl` d3fee360…、`router-frozen.jsonl` 6af35637…）的报告与上一次（第六个提交）逐字相同：ws unanswered 326（known-slow 308）、aggregate 0；router unanswered 620（known-slow 520）、aggregate 0。聚合的门槛与发出条件没变，只多带了请求明细。

开销：`BenchmarkPending2000`，没有未回答：约 10.6 µs、0 分配（不变）；20 条未回答：约 18.1 µs、64 次分配、10.9 KB（上次记录 17.3 µs、64 次、8.4 KB；多的是每条 Conn 多一个字符串头）。聚合窗口里有事件的对，每次扫描多拷一份请求切片（以前也每次建三个 map）；没有 unanswered 时没有额外开销。

未验证 / 疑点：
- 都没有在实验室跑。
- url-test 刚换节点时聚合到达：窗口里大多是旧节点的事件，过滤后可能不够门槛被丢掉，而检测器已经给这一对记了 fired，30 s 内不再报；新节点上的卡顿最多晚 30 s 才聚合（这期间 `stalling` 在验证、确认里照样按当前节点起作用）。
- 名字匹配：链首是叶子节点的名字（实验室日志 `chain=甲骨文-3/甲骨文/CDN` 证实），与 `firstPath` 叶子的 `Name()` 比。某种组若给不出真正的叶子（`Unwrap` 停在中间，例如 relay），名字对不上，过滤后什么都不剩，这个成员就没有第 2 层证据了（偏向不降级）。我们的配置里成员是节点或 rx url-test。
- 降级期间的聚合不记入全局护栏：这是我从"不算证据"推出来的，协调方没有明说。一个成员降级后，另一个成员 30 s 内的聚合不再算 widespread，按它自己的证据走（仍要过验证和 control）。blip-ab 这类两个成员同时坏的场景，可能因此多降级一个成员；没测。
- 回来以后：降级期间那些请求的 unanswered 事件在检测器窗口里最多留 30 s；成员恰好在这 30 s 内回来，下一次扫描可能用这些旧事件聚合，重新开始验证。没处理（实验室 blip-a-20s r1 最后一次 unanswered 在回来前约 85 s）。
- one-node-bad 里旧节点上挂着的连接不会被断开（成员没有降级），按原来的方式等应用超时，与 rx8i 相同。
- 静默期规则现在每次 `cue` 都先读一次当前节点和 hub（以前只在静默期内才读）；只在线索路径上，没测开销。

### 回放

| trace | 范围 | rx8j | rx8k |
|---|---|---|---|
| 工作站 ws-since1849 | 18:49–22:26，13041 次扫描，unanswered 3（known-slow 1） | 0 | 0（报告逐字相同） |
| 路由器 router-20261211-1232，冻结的前 37000 行 | 12:32–23:09，36380 次扫描，unanswered 511（known-slow 427） | 0 | 0（报告逐字相同） |

路由器的文件还在增长，所以冻结了一份前缀，两版在同一份上比较（rx8j 版是临时拷贝 HEAD 的 detector.go 跑的）。

第四个提交（降级时断开）：工作站 ws-20261211-1223 同样还在增长，冻结一份（去掉最后一行，46302 行，12-11 12:23 – 12-12 01:15，46301 次扫描），1df2e67d 与本提交的报告逐字相同：unanswered 326（known-slow 308）、late-answer 241、closed-unanswered 85、closed-after-short-reply 393、aggregate 0。回放只走 `Step`，不调 `Pending`，所以这只说明聚合没变。分键改变只会影响达到阈值的键；两份 trace 上非 known-slow 的 unanswered 很少（2 条、84 条），没有任何键达到阈值，所以计数不变。这只说明没有新增误报，不说明能抓到真故障。

第六个提交（再聚合）：两份冻结的 trace 上改前（e81a3c8b）、改后报告逐字相同，aggregate 都是 0。
- 工作站 `/tmp/rx8k-mut/ws-frozen.jsonl`（即上面那一份，sha256 d3fee360…，46301 次扫描）：unanswered 326（known-slow 308）、aggregate 0 → 0。
- 路由器 router-20261211-1232 重新冻结一份（去掉最后一行，48660 行，12-11 12:32 – 12-12 02:24，48040 次扫描，`/tmp/rx8k-mut/router-frozen.jsonl`，sha256 6af35637…）：unanswered 620（known-slow 520）、late-answer 315、closed-unanswered 306、closed-after-short-reply 800、aggregate 0 → 0。
再聚合只发生在已经报过一次的键上；两份 trace 上没有任何键报过，所以计数不可能上升。这同样只说明真实流量上没有新增误报。

### 复杂度

生产代码净增约 220 行（不计注释和空行：新增 257，删除 37），设计预算约 215 行。其中约 15 行是把 `memberProof` 的锁内部分原样挪到 `proveLocked`。第二个提交（续期补全与 control 护栏）再净增 34 行（新增 42，删除 8），合计约 254 行，超出预算约 40 行，超出部分就是这项补全。第三个提交（确认门改为此刻仍未回答）净减 16 行（新增 35，删除 51），合计约 238 行。

### 未做 / 未验证 / 疑点

- 第一个提交里的续期不起作用：§17 的握手要求 ≥2 个域名回避，另一个到期后回归轮不再握手，成员在证据后 10m50s 回来，路径仍然是坏的（有没有续期都一样）。第二个提交按协调方的决定补上"续期目标单独让检查继续"和 control 护栏（见修改第 8 条），`TestRXStallRenewKeepsBrokenMemberOut` 固定了这个场景。
- control 护栏只试第一个 control，它恰好也坏（或者到这个目标的路也不通）时，按"不确定"处理：删样本、这一轮由 204 决定。这偏向放成员回来。没有 control（其他成员都不可用）时同样按不确定处理。
- 经 control 的握手占的是 M 那一轮的探测名额，一轮最多多一次握手；失败的那一次要等超时（探测超时，默认 2 s）。
- blip、flap、12-10 回放的数字（连接、失败、降级、退避、握手次数 2/6/6/18/0/3）与第一个提交完全相同。
- stall 证据的回避没有 TLS 样本（设计规定 addr 为 ""），而 `proveLocked` 对没有样本的证明会删掉这个目标已有的样本（§17 的规则：新回避不能配旧样本）。所以一个目标先被中继证明（有样本）、后来又被 stall 聚合覆盖，它的样本就没了，握手可选的样本变少。
- "此刻仍未回答"的代价：没被学成 known-slow 的长轮询（例如第一次出现的 long-poll 主机），两条挂在不同域名上，确认时会被当成仍在卡。它们要先凑成聚合才会触发验证，而聚合同样会被它们触发，所以这是聚合阈值本身的误报问题，不是确认门新增的。快照最多晚一次扫描（1 s）。
- 实验室 blip 场景里，晚回答会把那些主机标成 known-slow（1 h），之后它们上的卡顿不进聚合。这是 §18 的既有行为，本次没有改。
- 全局护栏在第二个成员的聚合到来时才生效：第一个成员可能已经因为自己的聚合降级（确认窗口 10 s，护栏窗口 30 s），护栏不会撤销已经发生的降级，只作废还在等的验证和确认。
- control 护栏只在确认时检查；`verify` 第一次选 control 时没有检查。
- `stallAt` 不随重载延续（同 proofs、cue 计数）。
- `tunnel.Proxies()` 没有加锁读包级变量（上游的读法相同）；与重载并发时形式上是数据竞争，测试里没有并发重载。
- sink 在采样器的 goroutine 上同步执行（`GetProxies`、加锁、可能启动验证 goroutine），没有测过对每秒扫描的耗时影响。
- 嵌套 fallback 套 fallback（[leaf, F2, F1]）时 (leaf, F2) 和 (F2, F1) 两个键都会聚合，两个组各自处理同一阵卡顿。只在 rxstall 层测了分键，没有端到端测两个 rx fallback。
- 没有在实验室或真实环境跑过：pmtu-vision 从故障到降级的时间、回切 backoff、误报都未验证（设计 §5 的验收由协调方负责）。

### Codex 审查（rx8k，2026-12-12）的取舍

报告：docs/rx8k-review-codex.md（主仓库）。10 条都有复现测试，但能复现不等于值得改；逐条按"真实环境多久触发一次、触发了伤多大"判断，只改第 2 条。

| # | 发现 | 真实触发 | 影响 | 处理 |
|---|---|---|---|---|
| 2 | 先有一条单目标中继提示（真实流量里每小时上百次），10 s 后卡顿验证直接降级，跳过 8 s 复查和"对照也在卡"护栏 | 常见 | 短断网被冤枉降级并断连，等于 8 s 复查形同虚设 | **已改**：只因卡顿而判坏时一律走确认（1 行），测试 TestRXStallLateVerificationStillNeedsConfirm，去掉修改即失败 |
| 1 | 采样协程读 tunnel.Proxies() 与重载替换该变量构成数据竞争 | 重载时（每天几次） | 重载只整体替换 map 变量、不改旧 map，读到旧 map 的组已退役会被跳过；-race 报警，无实际后果 | 不改 |
| 3 | 手动钉住已降级成员时仍断它的连接 | 罕见（很少钉 fallback） | 断的都是 ≥4 s 无应答的连接，本就是死的 | 不改 |
| 4 | 成员恢复的瞬间某次扫描仍断一条连接 | 毫秒级窗口 | 至多一条 ≥4 s 无应答的连接 | 不改 |
| 5 | url-test 换节点时混合叶子的聚合被丢弃后，节流压住当前节点证据 | 少见 | 至多迟一个窗口（30 s）；新请求会产生新事件 | 不改 |
| 6 | 8 s 复查期间对照 url-test 换到坏节点 | 罕见（需对照也恰好换到坏节点） | 一次误降级 | 不改 |
| 7 | 降级期间的卡顿在恢复后 30 s 内参与凑数 | 偶尔 | 至多两个目标回避 10 min + 一次验证（验证要求"此刻在卡"，不会直接降级） | 不改 |
| 8 | url-test 套 url-test 找不到真实叶子 | 当前配置没有这种嵌套 | 第二层对该成员失效（偏向不出手） | 不改，并入嵌套组议题 |
| 9 | 作废的回切轮次仍续期回避 | 罕见（握手期间恰好换节点） | 一个目标多回避 10 min | 不改 |
| 10 | 计数检查与断开之间的微秒窗口 | 极罕见 | 一个刚回复的请求被断，应用重试 | 不改 |
