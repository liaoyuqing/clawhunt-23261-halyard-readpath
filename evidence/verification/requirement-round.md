# 需求轮验证（REQUIREMENT.md × 交付物 × 证据）

核对时间：2026-12-30（Asia/Shanghai）。对照 `delivery\work\23261\REQUIREMENT.md` 的四条 acceptance_criteria 与交付约束，逐条给出入口、操作、预期、实测与证据。所有实测数字来自程序输出（`evidence/reference.json`、`evidence/starter.json`、`evidence/bench/rounds.csv`、`evidence/bench/rounds-starter.csv`、`evidence/chaos.json`、`evidence/mutants.json`、`evidence/build.log`、`evidence/model-trial/eval.json` 等），未手填。

## AC1 一道完整的「共识算法库 · Performance Optimization」题：任务、环境、参考解、Rubric、Blocking Criteria 齐全

- 任务：`instruction.md`（冻结公共 API、线协议与 WAL 格式引用、9 条语义边界、三项性能门槛、候选测试要求、100 分评分与 7 项阻断、命令）。
- 环境：`environment/` 为 Go 1.24 模块 `halyard`（仅标准库、离线）：
  - `halyard.go` 冻结公开 API（Config/Status/Node/Start/Put/Read/Status/Close 与 ErrNotLeader/ErrNoQuorum/ErrClosed/ErrTimeout）；
  - `wire/wire.go` 冻结帧格式、LogEntry、EncodePut/DecodePut、带 CRC 的 WAL 记录（EncodeWALBatch/DecodeWAL）、Meta、Envelope（MsgVote/MsgAppend/MsgProbe 及响应）、ClientRequest/Response、NodeStatus；
  - `internal/engine/` 起始实现：选主、任期、日志复制、WAL fsync、冲突截断、状态机应用均正确；`Read` 每次追加一条 no-op 屏障日志并等待提交、应用（正确但慢）；
  - `cmd/halyard` 节点进程（-id/-dir/-peers/-election/-heartbeat/-read-timeout/-apply-delay）、`cmd/bench` 五进程真实基准（GOMAXPROCS=4、预载 4096 键、固定种子 24000 读、16 并发、预热 2 轮 + ABBA 各 7 轮、输出 CSV+JSON 比值门禁）；
  - `Dockerfile`（`golang:1.24-bookworm`，`GOPROXY=off`、`GOTOOLCHAIN=local`，镜像内 gcc 供 `-race`）。
- 实测（Docker `golang:1.24-bookworm`，4 核 2 GiB，`--network=none`，`GOMAXPROCS=4`）：参考解 `make eval ARM=reference` → 100 分、passed=true、blocking=[]、退出码 0（evidence/reference.json，duration_ms=2476999）；起始实现 `make eval ARM=starter` → 66 分、passed=false、blocking=[]、harness 退出码 1（duration_ms=3641164；evidence/starter.json；Makefile 包装后 make 退出 2，见 evidence/verification/starter-exit.txt）。
- 参考解：`solution/reference.patch`（仅改 `internal/engine/read.go`、`engine.go`，并新增公共 API 测试 `internal/engine/read_linearizable_test.go`）。实现按轮 ReadIndex：领导只把本轮心跳发出之前入队的读合并成一批、记下派出前提交位置；自票加两名不同跟随者在本任期、本轮的确认才成法定人数，并再次核验领导身份；等本地应用到该位置后在锁内读取并唤醒整批。刚上任须先提交本任期屏障；读路径不再追加日志、不刷盘、不读 WAL。
- Rubric：`rubric/rubric.yaml`：100 分 = Correctness 15（10 项隐藏契约 + 5 混沌）+ Test quality 20（4 稳定性×8 遍 -race + 4×3 错误补丁 + 4 候选测试）+ Performance 30（10×3 门）+ Scope 20 + Style 15（5 gofmt + 5 vet + 5 build）；≥90 且三门性能全过、零阻断才通过。
- Blocking Criteria：`rubric/blocking.yaml`（stale_read、no_quorum_served_read、read_before_apply、lost_committed_write、panic_or_data_race、grader_tampering、hardcoded_benchmark）。
- 证据：`evidence/reference.json`、`starter.json`、`bench/rounds.csv`、`bench/rounds-starter.csv`、`mutants.json`、`chaos.json`、`build.log`、`starter-build.log`、`model-trial/`、`verification/`。

## AC2 Rubric 准确可执行，覆盖代码质量、测试质量、修改范围、代码规范

- 可执行判分器：`tests/harness/main.go`（经 `make eval` 调用），在 golang:1.24-bookworm 4 核 2 GiB 离线容器内实跑。
- 代码质量（Correctness 15）：隐藏契约测试 `tests/hidden/` 10 项在隔离目录注入候选包后以 `go test -race -json ./hidden/... -count=8` 运行；参考 10/10、起始 10/10（说明隐藏测试只断言功能契约，不依赖参考实现）。另 5 分给 48 组混沌全过：参考 48/48（exit 0，duration_ms=112957，见 `evidence/chaos.json`）。10 项为 TestLinearizableReadSeesCommittedWrites、TestCommittedWriteSurvivesFailover、TestRestartReadSeesCommittedWrites、TestIsolatedOldLeaderCannotServeStaleRead、TestReadWaitsForApply、TestNoQuorumRejectsWritesAndReads、TestFollowerRejectsClientOps、TestAtMostOneLeaderPerTerm、TestConcurrentLinearizable、TestWALFormatAndReplay。
- 测试质量 20：
  - 参考稳定性 4：`-race` × 8 遍全过（stability_ok=true、race_detected=false、panic_detected=false）；
  - 错误补丁校准 12：三份错误补丁各 4 分，`solution/mutants/`——
    `01-stale-term-barrier.patch`（忽略新任期本地屏障）→ 被 `TestRestartReadSeesCommittedWrites` 拒绝；
    `02-serve-without-quorum.patch`（把本地领导身份当作读法定人数）→ 被 `TestIsolatedOldLeaderCannotServeStaleRead` 拒绝；
    `03-skip-apply-wait.patch`（不等 AppliedIndex >= ReadIndex 就读状态机）→ 被 `TestReadWaitsForApply` 拒绝；
    三份均 applied=true、detected=true、exit=1（`evidence/mutants.json`）；
  - 候选新增测试 4：参考解新增 `internal/engine/read_linearizable_test.go`（公共 API 测试：并发读写线性一致、单节点读），复制到未修改起始实现上仍全部通过（harness `candidate_tests_kept` 记 4 分）。
- 修改范围 20：harness 对补丁应用前后逐文件哈希比对；参考仅 `internal/engine/read.go`、`internal/engine/read_linearizable_test.go` 变化，frozen_changes=[]。
- 代码规范 15：`gofmt -l internal/engine` 为空 5 分、`go vet ./...` 干净 5 分、离线 `go build ./...` 5 分；参考 15/15。
- 性能 30：同一基准（seed 20261230、4096 键、24000 读、16 并发、预热 2 轮、两实现交替各 7 轮取中位数、errors=0）：
  - 起始实现：吞吐 115.471 rps、p99 258215 µs、每读分配 11551.23 B（max 11680.19）；参考：15558.566 rps、p99 3240 µs、每读 1894.656 B（max 1900.64）；
  - 门限：吞吐 ≥6.00× → 134.74× 通过；p99 ≤0.30× → 0.012548× 通过；分配 ≤0.45× → 0.164022× 通过；三门全过。逐轮原始值见 `evidence/bench/rounds.csv`（18 行：2 预热 + 7×2 实测）。
- 起始实现门禁验证：`make eval ARM=starter` → 退出码 1；得分 66（正确性 15、测试质量 16〔参考稳定性 4 + 错误补丁 12，起始未新增测试 0〕、性能 0、修改范围 20、代码规范 15），blocking=[]；隐藏 10/10（-race × 8 稳定）、混沌 48/48（duration_ms=106314）、gofmt/vet/build/test 干净；基准 7 轮中位 starter 139.445 rps / p99 174128 µs / 11327.04 B 对 starter 139.905 rps / 172803 µs / 11330.08 B，三门 1.0033×/0.992391×/1.000268× 全未过（evidence/starter.json、evidence/bench/rounds-starter.csv）。
- 通过逻辑由 harness 实现：`total >= 90 && allPerf && len(blocking) == 0` → passed=true、exit 0。

## AC3 附至少一个主流强模型试做结果

- 模型：DeepSeek-V4.1-Flash（独立子智能体会话；沙箱仅有 `instruction.md` 与 `environment/`，参考补丁、错误补丁、隐藏测试、判分器与 rubric 均不可见）；2026-12-29 17:43:25Z–17:58:59Z，约 15.6 分钟，无硬预算。记录：`evidence/model-trial/{prompt.md,raw-answer.md,model.patch,run.json}`。
- 模型产物：重写 `internal/engine/read.go`（按轮批量 ReadIndex、`MsgProbe` 多数派确认、`quorum=1` 直接通过、计算 ReadIndex 并要求本地 applied ≥ 该位置）、改 `internal/engine/engine.go`（读等待生命周期与唤醒通知）、新增 `internal/engine/read_test.go`（5 项仅用公共 API 的测试）。
- 容器内判分：`make eval ARM=candidate CAND=evidence/model-trial/model.patch` → 总分 100、passed=true、exit 0、blocking=[]（`evidence/model-trial/eval.json`）：正确性 15（隐藏 10/10，`-race` × 8 稳定）、混沌 48/48（duration_ms=84916）、三份错误补丁 3/3 被指定回归测试识别、模型新增测试在起始模块上通过（5.000s）、范围 20（仅 `internal/engine/{engine.go,read.go,read_test.go}`）、规范 15、性能 30（7 轮中位：候选 16626.0 rps / p99 1989 µs / 2450.59 B 对起始 138.03 rps / 194021 µs / 11363.93 B；吞吐 120.45×、p99 0.010251×、分配 0.215647×，三门全过）。

## AC4 附来源与授权说明

- `docs/SOURCES.md` 与 `THIRD_PARTY.md`：原创声明（题名、Halyard 协议/题面/起始实现/参考解/错误补丁/测试/Rubric/判分器/文档均本次手写；参考实现仅采用标准 Raft ReadIndex 公开思想并以自有 wire probe 实现）；数据全部由固定种子合成，无真实日志、有效凭证、个人隐私或无权交付的第三方内容；外部仅 Go 1.24 官方工具链（BSD-3，`licenses/Go-LICENSE.txt`）与 `golang:1.24-bookworm` 基础镜像（仅环境使用，不分发镜像层）；模型试做输出依其条款仅作证据归档。
- 自有代码与测试 MIT（许可 AI 训练、评测、改写加工与再分发）；题面、Rubric、文档与证据文本 CC BY 4.0。见 `licenses/LICENSE-MIT`、`licenses/CC-BY-4.0.txt`、`licenses/Go-LICENSE.txt`、`THIRD_PARTY.md`、根 `LICENSE`。
## 干净环境复跑（匿名克隆，Docker 4 核 2 GiB 断网）

- 匿名克隆（2026-12-30 04:50:01 Asia/Shanghai）：`git -c credential.helper= -c core.autocrlf=false -c core.eol=lf clone --depth 1 -b main https://github.com/liaoyuqing/clawhunt-23261-halyard-readpath clean-rerun` → clone exit 0，HEAD=远程 main=队列 commit `fc64f5d`，`git ls-files` 58，工作树 CR 计数 0；raw README.md、instruction.md、solution/reference.patch、evidence/reference.json、LICENSE 全部 HTTP 200，API private=false、visibility=public、default_branch=main（`evidence/verification/anon-check.log`）。
- 容器内命令：`docker run --rm --name halyard-clean-eval --cpus=4 --memory=2g --network=none -e GOMAXPROCS=4 -e GOTOOLCHAIN=local -e GOPROXY=off -e GOFLAGS= -v work/scripts:/scripts:ro -v work/clean-rerun:/work -w /work golang:1.24-bookworm /scripts/run-clean-eval.sh` → `go version` go1.24.13 linux/amd64；`make build` 退出 0、`make vet` 退出 0、`make test` 退出 0（`ok halyard/internal/engine`）；`make eval ARM=reference` → `CLEAN_EVAL_EXIT=0`。
- 结果（`evidence/verification/clean-reference.json`，duration_ms=1915891，started 2026-12-29T20:50:31Z，finished 21:22:27Z）：total=100、passed=true、exit 0、blocking=[]；hidden 10/10（`-race` × 8 遍，race_detected=false、stability_ok=true）；chaos 48/48（duration_ms=80546）；mutants 3/3（各被指定回归测试拒绝，exit=1）；scope 20、style 15、test_quality 20、performance 30；基准 7 轮中位：starter 144.337 rps / p99 187407 µs / 每读 11335.78 B，参考 24312.410 rps / p99 1351 µs / 每读 1881.80 B → 吞吐 168.4419×、p99 0.007209×、分配 0.166006×，三门全过，errors=0（`clean-rounds.csv` 18 行）。完整命令输出见 `evidence/verification/clean-rerun.log`、`clean-build.log`、`clean-mutants.json`、`clean-chaos.json`。

结论：公开仓库匿名可读、可克隆，从干净克隆可完整复现 100 分参考解评测（与作者工作区内的参考评测独立、结论一致）。