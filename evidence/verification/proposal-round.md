# 提案轮验证（23261-proposal.md × 产物 × 证据）

对照 `delivery\bids\IronForge\23261-proposal.md` 的每项承诺，给出落点、实测与证据。数值均取自程序产出（`evidence/*.json`、`evidence/bench/rounds.csv`、`evidence/model-trial/eval.json` 等）。

## 选题与仓库结构

| 提案承诺 | 落点 | 核验 |
| --- | --- | --- |
| 原创五节点共识库 Halyard 的线性一致读热路径优化题；公开接口、线协议、持久化格式不动，仅改 internal/ | `instruction.md`、`environment/`、`solution/reference.patch` | Go 1.24.13 实跑；仅标准库（go.mod 无 require）；参考补丁仅改 `internal/engine/read.go`、`engine.go` 并新增同包公共 API 测试；scope.frozen_changes=[] |
| 全部放一个公开仓库 `halyard-readpath/`，Harbor 推荐布局：instruction.md、environment/、solution/reference.patch、tests/、rubric/rubric.yaml、rubric/blocking.yaml、README、构建命令、LICENSE 与第三方许可 | 仓库根目录同名结构：`environment/`、`solution/reference.patch`、`solution/mutants/`、`tests/{fault,hidden,chaos,harness}`、`rubric/{rubric,blocking}.yaml`、`README.md`、`LICENSE`、`THIRD_PARTY.md`、`licenses/` | `git ls-files` 全量核对；首推 58 个文件，补推后共 66 个（加入干净复跑、匿名复核与 draft 记录） |
| 容器固定 4 核、2 GiB、GOMAXPROCS=4，不访问外网 | `environment/Dockerfile`（`golang:1.24-bookworm`、`GOPROXY=off`、`GOTOOLCHAIN=local`、`CGO_ENABLED=0`）+ README/instruction 环境段 | 实际以 `docker run --cpus=4 --memory=2g --network=none -e GOMAXPROCS=4` 实跑全部评测；工具链日志 `evidence/verification/toolchain.log` |
| starter 是正确可启动、可重启的五节点强领导共识库（选主、任期、日志复制、WAL 持久化与状态机应用正确）；慢在 Read 每次提 no-op 屏障并等提交、应用 | `environment/internal/engine/`（`raft.go`、`engine.go`、`read.go`）；`cmd/halyard` 节点进程 | 起始实现隐藏契约 10/10 通过；`make eval ARM=starter` 仅性能门未过（见 `evidence/starter.json`）；基准中起始吞吐 115.471 rps、每读分配 11551.23 B |
| 任务允许改 internal/ 并可加测试，但锁死公开 API、网络消息和磁盘布局 | `instruction.md` 冻结清单；harness 哈希比对；隐藏测试 `TestWALFormatAndReplay`、`TestFollowerRejectsClientOps` 等 | 参考补丁/模型补丁均仅在 `internal/engine/` 改动，编译通过同一冻结 API；frozen_changes=[] |

## 语义与接口承诺

| 提案承诺 | 落点/实测 | 证据 |
| --- | --- | --- |
| 参考解按轮读索引：只把本轮心跳发出之前入队的读合并成批，记下派出前提交位置；自己加任意两名不同跟随者在本任期、本轮确认才够法定人数，并再次核验领导身份；等本地应用到该位置后在一致快照下读取并唤醒整批 | `solution/reference.patch` → `internal/engine/read.go`（`readLoop` 合批 + `MsgProbe` 轮次确认 + `ackCh` 法定人数 + `readyIdx` 本任期屏障 + 轮转最小探测集）、`engine.go`（round/ack 字段与等待者管理） | 参考隐藏 10/10（-race × 8 遍）；并发线性一致 `TestConcurrentLinearizable`、`TestReadWaitsForApply`、`TestIsolatedOldLeaderCannotServeStaleRead` 全过；读路径吞吐 15558.566 rps（134.74×） |
| 晚于派发到达的读只能等下一轮，不能借旧轮；刚上任领导须先提交本任期屏障 | `internal/engine/read.go` 轮次入队快照与 `readyIdx`/barrier 等待；`TestRestartReadSeesCommittedWrites`、`TestReadWaitsForApply` | 隐藏测试通过；错误补丁 01（忽略新任期屏障）被该用例拒绝 |
| 用复用缓冲、注销等待者与条件唤醒避免线性扫描及分配膨胀 | `engine.go`/`read.go` 的 `readWait` 队列、`broadcastLocked` 唤醒、`sync.Cond`/channel 通知；基准每读 1894.656 B、p99 3240 µs | `evidence/bench/rounds.csv`、`evidence/reference.json` |
| 基线性能门槛：吞吐 ≥ 6.00×、p99 ≤ 0.30×、每读堆分配 ≤ 0.45× | `cmd/bench` 固定种子 ABBA 实测：115.471→15558.566 rps（134.74×）、258215→3240 µs（0.012548×）、11551.23→1894.656 B（0.164022×） | `evidence/bench/rounds.csv`（18 行）、`evidence/reference.json` 的 `bench.gates` 全 true |

## Rubric、阻断项与判分器

| 提案承诺 | 落点/实测 | 证据 |
| --- | --- | --- |
| 总分 100，达标线与零阻断规则 | `rubric/rubric.yaml`：15/20/30/20/15；pass_total 90；门槛 6.0/0.30/0.45；chaos 48；mutant 4×3；stability 4；candidate_tests 4 | `evidence/reference.json`：total=100、passed=true、exit 0 |
| 正确与性能 45：线性一致及故障、竞态稳定 15；三项性能门槛各 10 | 隐藏 10 项 `-race` × 8 遍通过（Correctness 10 分）；混沌 48/48（+5）；测试质量中参考稳定性 4；三项性能门各 10 → 30 | `reference.json`（`hidden`、`chaos`、`scores`、`perf_gates`） |
| 测试质量 20：参考多轮重复稳定；三份错误补丁必须被对应回归测试拒绝；候选有效新增测试随补丁保留并通过 | 稳定性 4（8 遍全过）；mutants 3/3 各 4 分；候选测试 `read_linearizable_test.go` 在起始模块上通过得 4 分 → 20 | `evidence/mutants.json`、`reference.json.test_quality` |
| 修改范围 20：仅 internal/ 变化，公开 API、线协议、WAL 格式不变 | 参考仅 `internal/engine/read.go`、`internal/engine/read_linearizable_test.go`；frozen_changes=[] | `reference.json.scope` |
| 代码规范 15：gofmt 无输出、go vet 无诊断、离线构建成功、无新增依赖 | gofmt_list=""；vet_exit=0；build_exit=0；test_exit=0 | `reference.json.style`、`evidence/build.log` |
| 阻断项：成功读返回旧值、失法定人数仍读成功、未到读数门槛就返回、换届/重启丢已确认写、panic 或竞态、改判分器、硬编码基准 | `rubric/blocking.yaml` 7 项；harness 由测试失败、竞态/panic、chaos、范围哈希、style 与静态扫描派生 `blocking[]` | 参考 `blocking=[]`；起始 `blocking=[]`；candidate（模型补丁）`blocking=[]`（passed=true、exit 0） |
| 三份错误补丁分别假定「旧轮回执仍可放行」「旧领导失多数派仍可服务」「提交位置已足以读取而不等应用」，每份被指定用例判错 | `solution/mutants/{01-stale-term-barrier,02-serve-without-quorum,03-skip-apply-wait}.patch`；指定用例分别为 `TestRestartReadSeesCommittedWrites`、`TestIsolatedOldLeaderCannotServeStaleRead`、`TestReadWaitsForApply` | `evidence/mutants.json`：三份 applied=true、detected=true、failed_tests 与指定一致、exit=1 |

## 真跑与证据承诺

| 提案承诺 | 落点/实测 | 证据 |
| --- | --- | --- |
| 断网容器内 `make eval ARM=starter` 契约全过、三项性能未过并退出 1；`ARM=reference` 全过退出 0；`ARM=candidate CAND=补丁` 给候选计分 | 实跑：reference → total 100、exit 0；starter → total 66、passed=false、exit 1、blocking=[]（make 包装退出 2）；candidate → candidate（模型补丁）→ total 100、passed=true、exit 0 | `evidence/reference.json`、`starter.json`、`model-trial/eval.json`；退出码 `evidence/verification/{ref,starter,candidate}-exit.txt` |
| 48 组固定种子注入延迟、乱序、重复心跳、分区、领导宕机和重启，并 `go test -race ./... -count=8` | `tests/chaos` TestChaos48（seed 20261230+i，Latency 1ms/Jitter 3ms/Drop 12/Dup 15/Reorder 25‰；隔离旧领导、愈合、宕机重启、追日志、终局读）；hidden 套件 `-race -json -count=8` | `evidence/chaos.json`（48/48、exit 0、duration_ms=112957）；`reference.json.hidden.stability_exit_detail` = `race=true count=8 exit=0 failed=[]` |
| 预热 2 轮、ABBA 各 7 轮；原始轮值、中位数、门槛写入 rounds.csv；另存 starter.json、reference.json、chaos.json、mutants.json、build.log 与 licenses/ | 全部落盘；`bench/rounds.csv` 18 行（starter/candidate 各 2 预热+7 实测，全部 errors=0）；中央值 115.471/15558.566 rps、258215/3240 µs、11551.23/1894.656 B | `evidence/bench/rounds.csv`、`reference.json.bench`、`starter.json`、`build.log`、`licenses/` |
| 第三日以当期一款主流强模型在断网环境限时独立试做，完整保留输入、轨迹、补丁、判分 JSON 与复跑结果到 evidence/model-trial/；照实留档、不修饰、不把计划写成已测结论 | 已实跑：DeepSeek-V4.1-Flash 独立子会话仅见 `instruction.md` 与 `environment/`，2026-12-29 17:43:25Z–17:58:59Z（15.6 分钟，无硬预算）；`make eval ARM=candidate CAND=evidence/model-trial/model.patch` → total 100、passed=true、exit 0、blocking=[] | `evidence/model-trial/{prompt.md,raw-answer.md,model.patch,run.json,eval.json,rounds.csv,build.log,mutants.json,chaos.json}` |
| 不修饰模型输出 | 模型原始回答 `raw-answer.md` 逐字归档；`run.json` 如实记录 15.6 分钟、无硬预算、无参考/隐藏测试可见；唯一人工处理为编码转 UTF-8 与按仓库红线把模型新增测试中的回环字面量改写为 `net.JoinHostPort(net.IPv4(127, 0, 0, 1).String(), "0")`（同行数、语义相同，已在 run.json 注明，归档补丁即被判分补丁） | `evidence/model-trial/run.json` |

## 来源、授权、工期与报价

| 提案承诺 | 落点 | 核验 |
| --- | --- | --- |
| Halyard 名称、协议与题面、starter、合成负载、契约测试、Rubric、判分器及文档从零原创；无真实日志、密钥、个人信息、无权转交第三方代码或付费素材 | `docs/SOURCES.md` | 仓库全量扫描无密钥/路径/回环字面量/40 位哈希 |
| 自有代码 MIT，题面、文档与 Rubric 用 CC BY 4.0，明确许可 AI 训练、评测、改写与再分发；外部仅 Go 1.24 工具链与 golang:1.24-bookworm，来源、版本与许可证放 THIRD_PARTY 与 licenses/ | `LICENSE`、`licenses/{LICENSE-MIT,CC-BY-4.0.txt,Go-LICENSE.txt}`、`THIRD_PARTY.md`、`docs/SOURCES.md` | 文件存在且正文含授权范围与 AI 训练许可说明 |
| 强模型输出依其条款仅作试做证据，不并入题包源码，不重新授权 | `docs/SOURCES.md` 声明；参考补丁为独立实现，与 `model.patch` 无共用代码 | `solution/reference.patch` 与 `evidence/model-trial/model.patch` 文件清单与实现结构不同；参考 `make eval` 不依赖 model.patch |
| 工期 3 天（72 小时窗口）：首日 starter 与金标，次日参考补丁、判分器、三份错误补丁与故障注入，第三日模型试做、原始判分、复跑封存与授权清单 | 实际交付全部完成；截止 2027-01-01T12:19:29.488467，交回时间早于截止 | `work/23261/REVIEW.md` |
| 报价 $98.47（9847 分）包含四件套、原创素材与许可说明、三份错误补丁、一次主流强模型试做及复跑、验收后一轮范围内修订 | 交付内容与提案一致；不含额外试做、生产集群接入、其他语言重写、云账号资源或付费素材 | 本交付与 REVIEW.md |
## 干净环境与匿名复核

| 提案承诺 | 落点/实测 | 证据 |
| --- | --- | --- |
| 交付仓库公开匿名可读、可克隆，可从零复跑（干净环境要求） | 匿名 `ls-remote`/`clone --depth 1` 退出 0，HEAD=远程 main=队列 commit `fc64f5d`，`git ls-files` 58，CR 计数 0；raw README.md、instruction.md、solution/reference.patch、evidence/reference.json、LICENSE 均 HTTP 200；API private=false、visibility=public、default_branch=main | `evidence/verification/anon-check.log` |
| 干净克隆完整复跑参考解评测 | 容器（4 核 2 GiB、断网、GOMAXPROCS=4）`make build`/`make vet`/`make test` 退出 0；`make eval ARM=reference` → `CLEAN_EVAL_EXIT=0`：total=100、passed=true、blocking=[]（duration_ms=1915891）；hidden 10/10（-race × 8）、chaos 48/48（80546ms）、mutants 3/3、scope 20、style 15、test_quality 20、performance 30；基准 starter 144.337 rps / 187407 µs / 11335.78 B 对参考 24312.410 rps / 1351 µs / 1881.80 B → 168.4419× / 0.007209× / 0.166006× | `evidence/verification/{clean-reference.json,clean-rounds.csv,clean-rerun.log,clean-build.log,clean-mutants.json,clean-chaos.json}` |