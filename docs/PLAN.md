# mihomo-rx：url-test / fallback 稳健选路补丁计划（草案，待批准）

日期：2026-12-09　基线：MetaCubeX/mihomo v1.19.34（稳定标签线）

## 0. 目标与非目标

**目标**（来自实测，见记忆 project-mihomo-group-tuning）
1. url-test 不再因“一次测速恰好好看”选中抖动节点（CF 优选 Oracle 节点：中位数 100–450 ms，频繁 0.5–5 s 尖峰，失败率最高 5/10）。
2. 当前节点出问题时离开要快（保持现有“最后一次失败立即切走”）。
3. fallback 不因嵌套 url-test 组的**单个**节点一次失败就整组判死、跳到 `优化线路节点`；Oracle 和低倍率都真的不行时，切换速度不比现在慢。

**非目标**：真实流量反馈打分（smart 那类）；改 load-balance/select；改 API/面板语义；多平台构建（只出 linux-amd64）。

**硬约束**
- 所有新行为由**新的可选组字段**开启；字段缺省时行为与上游逐位一致。
- 上游解析器忽略未知字段（`common/structure` 无 ErrorUnused，已在源码确认），所以新字段可以写进共享 Sub-Store 配置，原版内核（Mac Bettbox、OpenClash）照常运行。实现后要用原版 v1.19.34 实测加载一次带新字段的配置来确认。
- 新逻辑尽量放在新文件里，已有文件只加少量调用，降低自动 rebase 时的冲突。

## 1. 新字段（只作用于 `type: url-test`）

| 字段 | 类型/缺省 | 含义 |
|---|---|---|
| `score-window` | int，0 = 关闭 | 打分用的最近测速样本数（1–10；上游每个 URL 只保留 10 条历史） |
| `fail-penalty` | int ms，缺省 1000 | 窗口内每次失败加到分数上的惩罚 |
| `recheck` | bool，缺省 false | 被别的组（fallback 等）测速失败时，组内换一个节点立即复测一次 |

示例（写进 Sub-Store 共享配置，原版内核会忽略这些字段）：
```yaml
- name: 甲骨文云节点
  type: url-test
  tolerance: 50
  score-window: 10
  fail-penalty: 1000
  recheck: true
```

## 2. A：url-test 打分（`score-window > 0` 时生效）

数据：节点在组 `testUrl` 下的延迟历史（`ExtraDelayHistories()[testUrl].History`；provider 健康检查和组用同一 URL 时就是 provider 的样本。工作站 provider 间隔 60 s，所以 10 个样本 ≈ 10 分钟）。

- 取最近 W 条记录：成功样本的延迟中位数 `med`，失败次数 `f`（`Delay == 0` 记为失败）。
- `score = med + f × fail-penalty`；窗口里没有成功样本时分数为 +∞。
- 候选：`AliveForTestUrl == true`（最后一次成功）的节点，取分数最低的为 best；分数相同时按成员顺序。
- 切换规则（替换 `fast()` 里的 tolerance 判断，其余逻辑不变）：
  1. 手动固定（`selected`）的处理与上游相同。
  2. 当前节点不存在、或最后一次测速失败（`!Alive`）→ **立即**切到 best（和现在一样，保证离开够快）。
  3. 否则只在 `score(cur) > score(best) + tolerance` 时切换。
- 所有节点都没有成功样本时，退回上游原逻辑。

预期：飙高、常失败的节点分数被 `f × 1000` 拉高，不会再靠一次好看的测速当选；春川中转这类 0 失败、84 ms 的节点会长期胜出。

## 3. B：嵌套组复查（`recheck: true` 时生效）

问题：fallback 测 url-test 组时，`adapter.Proxy.URLTest` 只通过组当前节点做一次 HEAD；失败了，组的 alive 就变 false，fallback 的 `findAliveProxy` 直接跳到下一个成员。

方案：
- `adapter/adapter.go` 里的 `Proxy.URLTest`：把“拨号 + HTTP 测试”这段抽成一个内部函数（逻辑不变），然后加一个可选接口钩子：
  ```go
  // constant 包里新增
  type RecheckURLTester interface {
      RecheckURLTest(ctx context.Context, url string, firstErr error, test func(ctx context.Context, p C.Proxy) (uint16, error)) (uint16, error)
  }
  ```
  第一次测试失败、而且被测的 adapter 实现了这个接口并开启了 recheck 时，交给它复查一次；复查的结果作为这次 URLTest 的结果（defer 里照常记录 history/alive）。
- URLTest 组的 `RecheckURLTest`：
  1. 记下刚才失败的当前节点 `bad`。
  2. 在其余**最后一次测速成功**的节点里按 A 的分数（A 关闭时按最后延迟）选 `next`；没有候选就直接返回原错误。
  3. 直接用 `next` 测同一个 URL（这次测试会写进 `next` 自己的历史，没问题）。
  4. 成功：把组的 `fastNode` 设为 `next`（真实流量也立刻换走），返回成功；失败：返回错误，fallback 照常往下切。
- 时间预算：复查用**另一个**同样长度的超时（从父 ctx 派生、去掉父 deadline，但父 ctx 被**取消**时要跟着取消，比如健康检查关闭）。一轮检查最长 2×timeout，errgroup 能接受。
- 防递归：复查只换一次节点，不嵌套触发；复查期间组内节点再嵌套的组不复查。
- 不改 `healthcheck.go`（近一年 0 次提交，保持不动）。

预期：单节点抖动 → 复查命中另一个好节点 → fallback 不跳；Oracle 和低倍率都坏 → 复查也失败 → 切换时间和现在一样（同一轮检查内完成）。

## 4. 代码落点

| 文件 | 改动 |
|---|---|
| `adapter/outboundgroup/rx_score.go`（新） | 打分、选 best、切换判断、recheck 实现 |
| `adapter/outboundgroup/rx_score_test.go`（新） | 单元测试（假 Proxy 喂历史） |
| `adapter/outboundgroup/urltest.go` | 结构体加 3 个字段；`fast()` 里按开关调新函数（约 10 行） |
| `adapter/outboundgroup/parser.go` | 解析 3 个新字段（约 5 行） |
| `adapter/adapter.go` | 抽出测试函数 + recheck 钩子（约 15 行） |
| `constant/adapters.go` | 新接口（约 5 行） |
| `docs/rx/` | 本计划和使用说明 |

## 5. 测试

单元测试（`go test ./adapter/... ./constant/...`，全部基于确定性的假节点）：
1. 字段缺省时：选择结果和上游原函数在随机历史上逐例一致（对拍）。
2. 抖动节点（1 次 60 ms + 4 次失败）和稳定节点（10×120 ms）：A 开启时选稳定节点，关闭时选抖动节点。
3. 当前节点最后一次失败 → 立即切换；分数差在 tolerance 内 → 不切换。
4. recheck：当前节点失败、另一个节点正常 → 组的 URLTest 返回成功、`fastNode` 已换；全部失败 → 返回错误；父 ctx 取消 → 立即返回。
5. 带新字段的配置用**原版 v1.19.34** 解析不报错（集成脚本）。
6. `go vet`、`-race` 跑 outboundgroup 包。

实机验收（工作站，一两天）：
- 打开 debug 日志，统计 fallback 组停在 `优化线路节点` 的时间，对比打补丁前（之前实测有一段时间所有 fallback 组都在优化线路上）。
- url-test 当前节点的失败率、中位延迟，对比打补丁前。
- 内存和上游版本相当（只多每组几个字段）。

## 6. 仓库与 CI

- 仓库：GitHub `rrmmxxuu/mihomo-rx`（公开，**普通仓库，不用 GitHub 的 fork 按钮**：fork 出来的仓库默认禁用 Actions，计划任务也不跑）。
- 分支：
  - `rx`：补丁提交，基于当前基线标签（开始时是 v1.19.34）。
  - `rx-ci`（默认分支）：只放我们的 workflow 和 docs。计划任务只从默认分支运行；上游的 workflow 不在默认分支上，就不会被我们的推送触发。
- 标签：用 `rx-v1.19.34.1` 这种格式，**不能以 `v` 开头**（上游 build.yml 匹配 `v*` 标签）。
- `sync.yml`（每天跑一次 + 可手动触发）：
  1. 拉上游标签，找最新的 `v1.*` 稳定标签；如果已经有对应的 `rx-` Release，就结束。
  2. `git rebase --onto <新标签> <旧基线> rx`。
  3. 跑 `go test` 第 5 节的单元测试和 `go test ./adapter/...`，然后编译 linux-amd64（`CGO_ENABLED=0 GOAMD64=v1`，`-tags with_gvisor`，ldflags 版本号填 `v1.19.35-rx`）。
  4. 成功：强推 `rx`、打标签、发布 Release。产物命名和上游一致：`mihomo-linux-amd64-<版本>.gz`，这样 clash-for-linux 设置 `MIHOMO_DOWNLOAD_BASE` 后可以直接下载。
  5. 失败（rebase 冲突或测试不过）：开一个 issue，附上日志，不发布。
- 仓库长时间没有活动的问题：公开仓库 60 天没有活动，计划任务会被自动停用。上游每 2–4 周发一版，sync 每次都会推送提交，正常情况下不会触发；workflow 里再加一个兜底：超过 50 天没有推送就推一个空的 keepalive 提交。
- 客户端不自动更新，需要时手动下载 Release 替换。

## 7. 执行顺序

1. 用户批准本计划。
2. 创建仓库、推送基线（我来做）。
3. Codex（gpt-6.2-sol xhigh）实现 A + B 和单元测试 → Codex review → 我核对测试结果。
4. Codex 写 `sync.yml`，先手动触发一次，产出 `rx-v1.19.34.1`。
5. 工作站换内核（保留 `bin/meta-backup` 回滚），Sub-Store 给两个 url-test 组（以及优化线路组）加新字段，开始实机验收。

## 8. 待定问题

- `fail-penalty` 缺省 1000 ms 合不合适：先这样上线，看实机数据再调。
- recheck 选下一个节点时，要不要跳过最近 W 个样本里失败率 ≥50% 的节点：A 开启时分数已经覆盖了这一点，先不单独加规则。
- `下载服务` 组里残留的手动固定（指向一个已经不存在的名字），切换内核前先通过 API 清掉。
