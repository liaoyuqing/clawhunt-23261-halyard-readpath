# Halyard 线性一致读热路径优化题包

本仓库是一道完整的、可离线复现的 Go 性能优化题：原创五节点强领导共识键值库
**Halyard** 的线性一致读热路径优化。starter 对每次读都追加一条带 WAL fsync 的
no-op 屏障日志并等待提交、应用；参考解改为按轮合并的 ReadIndex 法定人数确认，
读路径不写日志、不刷盘、不经状态机写屏障。

## 仓库结构

```text
instruction.md                 题面：冻结契约、语义、性能门槛、评分与阻断项
environment/                   Harbor 环境（Go 模块 halyard，纯标准库、离线）
  halyard.go                   冻结公开 API 包装
  wire/                        冻结线协议、WAL 编码、客户端请求/响应
  internal/engine/             唯一允许改动的目录（起始实现在此）
  cmd/halyard/                 单节点进程入口
  cmd/bench/                   五进程 ABBA 基准驱动
  Dockerfile                   golang:1.24-bookworm 离线环境（含 gcc 供 -race 使用）
solution/reference.patch       参考实现补丁（仅 internal/engine/：read.go、engine.go 字段与新增线性一致读测试）
solution/mutants/*.patch       三份错误补丁（旧任期屏障 / 无多数派仍读 / 不等应用）
tests/hidden/                  隐藏契约测试（线性一致、切换、重启、分区、应用等待、WAL、竞态）
tests/chaos/                   48 组固定种子故障注入（延迟、乱序、重复、丢包、分区、宕机、重启）
tests/fault/                   回环故障注入代理（按有向链路可控丢弃/延迟/乱序/重复）
tests/harness/                 评测编排：补丁、范围、规范、隐藏/混沌/错误补丁校准、基准
rubric/rubric.yaml             100 分评分规则与门槛数值
rubric/blocking.yaml           阻断项清单
evidence/                      程序产出的 JSON、CSV、日志与强模型试做记录
licenses/                      MIT / CC BY 4.0 / Go 工具链许可
THIRD_PARTY.md                 外部组件（Go 工具链、评测镜像、模型输出）清单与许可
docs/SOURCES.md                来源、原创声明与授权范围
```

## 环境与运行

需要 Go 1.24（仅标准库、无网络依赖）。在仓库根目录执行：

```text
make build        # cd environment && go build ./...
make test         # cd environment && go test ./... -count=1
make vet          # cd environment && go vet ./...
make fmt-check    # gofmt 检查
make eval ARM=starter        # 契约通过、性能门槛未过，harness 退出 1
make eval ARM=reference      # 参考解全过，退出 0
make eval ARM=candidate CAND=<补丁路径>
```

固定环境为 4 核 2 GiB 断网 Linux 容器，`GOMAXPROCS=4`。`environment/Dockerfile`
基于 `golang:1.24-bookworm`（自带 gofmt、go vet、gcc），`GOPROXY=off`、
`GOTOOLCHAIN=local`。运行方式：

```text
docker build -t halyard-env environment/
docker run --rm --cpus=4 --memory=2g --network=none -v "$PWD:/work" -w /work halyard-env make eval ARM=reference
```

## 起始实现与参考解

- starter：五节点 Raft 式强领导库，选主、任期、日志复制、WAL fsync 持久化、
  冲突截断、状态机应用均正确；`Read` 在 `readMu` 上串行，每次读追加一条
  no-op 屏障日志并等待多数派提交与应用，因此把整条写路径成本付在每次读上。
- 参考解：`internal/engine/read.go` 实现按轮合并的 ReadIndex：领导把本轮入队
  的读合并成一批，记录派出前的 `commitIndex`，仅向 `quorum-1` 个跟随者发出
  带任期与轮次编号的轻量探针；收到足够确认后等待本地 `AppliedIndex >= readIndex`，
  在一致快照下一次回答整批调用者；晚到读进入下一轮；刚上任领导在自任期屏障
  提交前不服务读；探针回执按轮次标记复用通道，更高任期立即退位。
- 三份错误补丁：

| 补丁 | 错误 | 对应回归测试 |
| --- | --- | --- |
| `01-stale-term-barrier.patch` | 跳过新任期屏障等待，重启后用旧提交位置放行读 | `TestRestartReadSeesCommittedWrites` |
| `02-serve-without-quorum.patch` | 把本机领导状态当作读法定人数，失去多数派仍服务 | `TestIsolatedOldLeaderCannotServeStaleRead` |
| `03-skip-apply-wait.patch` | 不等 `AppliedIndex >= ReadIndex` 就读状态机 | `TestReadWaitsForApply` |

## 评测（make eval）

```text
make eval ARM=starter                      # 契约/混沌/规范通过，性能门槛失败 → 退出 1
make eval ARM=reference                    # 参考实现全过 100 分 → 退出 0
make eval ARM=candidate CAND=<补丁路径>    # 候选补丁复跑全部检查
```

评测流程（harness 每次在全新临时目录中执行）：

1. 复制 `environment/` 到隔离目录；按 ARM 应用补丁（`git -c core.autocrlf=false apply`）。
2. 逐文件哈希对比，确认改动只在 `internal/engine/`（公开 API、线协议、WAL 格式不变）。
3. `gofmt -l internal/engine` 为空、`go vet ./...` 干净、`go build ./...` 成功、`go test ./...` 通过。
4. 运行 `go test -race ./hidden/... -count=8`：同一隐藏契约套件在竞态检测下连续 8 轮，任一轮失败即不稳定，记录逐项结果。
5. 运行 `go test ./chaos -run TestChaos48`，48 组固定种子故障注入。
6. 对参考解 + 每份错误补丁重放其指定回归测试，确认被拒绝（4 分/份）。
7. 在原始 starter 上运行候选新增测试（若有），确认可编译并通过（4 分）。
8. 用同一 starter 基线构建两套节点二进制（starter 与候选），`cmd/bench` 预热 2 轮后
   ABBA 交替各测 7 轮（每轮 5 个真实进程、4096 键、24000 次读、16 并发、固定种子），
   取中位数比较吞吐、p99、每次读堆分配字节。基准节点选举超时默认 2.5 秒，给
   fsync 抖动留余量；预载遇领导切换会重找稳定领导并重试同一键，整轮若被选主或
   I/O 扰动破坏则在新集群上重试该轮（最多 3 次），保证计入中位数的轮次无错误。
9. 汇总分数、阻断项、退出码，写 JSON / CSV / 日志。

## 证据（均由程序产出，未手写）

- `evidence/starter.json`、`evidence/reference.json`：harness 两臂完整结果、逐项分数、阻断项与退出码
- `evidence/bench/rounds.csv`：starter 与参考解 ABBA 每轮原始吞吐、p99、分配字节
- `evidence/mutants.json`：三份错误补丁对应回归测试的拒绝结果
- `evidence/chaos.json`：48 组固定种子混沌逐组通过数与故障配置
- `evidence/build.log`：参考解评测全程命令与原始输出
- `evidence/model-trial/`：主流强模型（DeepSeek-V4.1-Flash，隔离沙箱、仅题面与 starter）的限时试做原始回答、补丁、评分与复跑记录
- `evidence/verification/`：干净环境复跑、匿名克隆复核、双轮验证记录与工具链版本

## 许可

自有代码、测试与评测器：MIT；题面、文档与 Rubric：CC BY 4.0，并明文许可
AI 模型训练、评测、改写与再分发。详见 `licenses/` 与 `docs/SOURCES.md`。
全部内容原创；数据由固定种子合成，不含真实生产数据、密钥、个人信息或无权交付的
第三方内容。
