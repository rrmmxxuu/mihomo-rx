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
- `rxIsServerHello`：判定 `16 03 xx len len 02`，并要求记录长度 ≥4（能容纳完整的握手头）。

## 3. 偏离与取舍（均选较安全的一侧）

1. `failover-timeout` 只能在 1.0–1.5 s 内调小 T0（超出范围时夹紧）。否则 4 个尝试排不进 5 s。
2. 退避从回归时刻起算：
   - 回归后 ≤10 min 内再降级，升一级；≥30 min 清零；
   - 10–30 min 之间降级，保持当前级别（规格未定义）。
   - 级别对应 hold ×1 / ×2.5 / ×5（120/300/600 s）。
3. Unknown→Good 的条件：一次正常测速通过、一次连接获胜，或一次验证被推翻且有叶子通过。
4. alert 推进计划但不构成证据；只有 alert 时交付第一个。
5. 直接定路的情形：空的预写、非 TLS、先读后写、空闲中到达 D。直接定路的证据要等赢家吐出首字节才发。
6. 计划尾部会排上不合格成员（在合格成员之后），全员不合格时仍有路可走。
7. 探测要求 204，组里显式设了 expected-status 时以组为准。
8. "完整一轮全员失败"只在 URLTest.healthCheck 路径（由 onDialFailed 触发）上观测到。provider 的定时轮次由外层测速线索覆盖。
9. 不透明成员按 Unwrap 下钻到叶子来探测。WireGuard 之类绑定的情况无法判为"不可判定"。
10. ClientHello 只到一部分时，logMetadata 可能显示第一条路由的链。tracker 在定路后刷新，但刷新在 commit 之后立即进行、不在锁内，客户端可能早几微秒读到首包（测试用 Eventually）。
11. 按目标回避不支持由探测提前解除。
12. 见证者机制：规格要求"独立耗尽自身预算"才算证据，而计划时间表下（a2 在 T0+1 s 启动）m1 的备选叶子在赢家回复时往往还没耗尽预算。若在定路时直接取消，整组黑洞永远拿不到成员证据（§9.2 无法成立）。所以让它在预算内继续跑完，代价是救回路径上最多多占一个连接和一个 goroutine ≤1.5 s。常用路径不受影响。
13. 每个连接、每个内层 url-test 只调用一次上游 `onDialFailed`：上游的 "connection refused" 分支在锁外跑健康检查，并发两次是数据竞争。外层 fallback 本来就只对 a0 调用一次。
14. 上游 `onDialSuccess` 在锁外写 failedTimes。接力路径改用 `rxOnDialSuccess`：取同一把锁，锁忙时跳过，不在客户端 goroutine 上等待健康检查。上游自身路径未改。
15. 日志 `recovered (n rounds, …)` 中，n 是到回归时连续通过的轮数，hold 期间也会累计，所以可能大于 recover-checks；括号里只列最近 recover-checks 个延迟。
16. 策略成员（REJECT、REJECT-DROP、PASS、COMPATIBLE、DNS）终止计划，而不是被当作"失败的尝试"跳过（评审 bug 3）。排在后面的策略成员截断计划：前面的尝试都失败时，连接返回 ErrRXPlanExhausted，而不是去拨策略成员。这与上游一致：上游只拨所选成员一次。
17. ClientHello 记录在消息之后还带字节（规格未覆盖）：不重放，直接定为第一个路由，所有已接收字节原样交付。
18. websocket early-data（`websocketWithEarlyDataConn`）和 TFO（`tfoConn`）在懒拨号完成前，deadline setter 是空操作。重放写会触发真正的拨号/握手，可能卡住，直到协调器在定路时或 D 时关闭连接。所以这类连接的重放写受 D 约束而不是受预算约束。卡住的写算"未完成的重放"，不作证据（损失精度，不会误判）。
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
  - TestRXClassifyHello、TestRXIsServerHello。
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
- 上游 `GroupBase` 的 failedTimes 在 "connection refused" 分支与 healthCheck 中存在锁外写，属上游既有竞争。接力路径已尽量避免并发触发，但并发的不同连接之间仍可能触发（与上游相同）。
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
