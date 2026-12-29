已完成限时试做，结果如下。

1. 修改/新增文件与设计要点
- environment/internal/engine/read.go（重写）：Read 先入队，由单个 readLoop 按批合并；每批并发向所有 peer 发送 MsgProbe，达到多数派确认当前 term 领导权（quorum=1 直接通过）；确认后取 commitIdx 作为 ReadIndex，并要求 leader 本 term 的 barrier（readyIdx）已提交；读者各自等待 appliedIdx >= ReadIndex 后在锁内读取 kv。读路径不再追加日志、不 fsync、不读取 WAL/整条日志。
- environment/internal/engine/engine.go：新增 readDone 生命周期字段、readResult.idx；readWakeCh 改为容量 1 的通知通道；Close 不再关闭 wake channel，由 stopReadLoops 等待读循环退出。
- environment/internal/engine/raft.go：仅 gofmt 格式化，无逻辑改动。
- environment/internal/engine/read_test.go（新增）：5 个纯公开 API 测试——apply 等待、failover+restart、少数派 leader 拒读、并发读、单节点读。

2. 验证命令与关键输出（均在 environment/ 下执行）
- gofmt -l internal/engine：空。
- go build ./...：通过（无输出）。
- go vet ./...：通过（无输出）。
- go test ./... -count=1 -timeout 180s：ok halyard/internal/engine 3.516s。
- go test ./internal/engine/ -count=3 -timeout 240s：ok 8.753s。
- 将新增 read_test.go 放到还原的 starter 逻辑副本上运行：全部 5 个新增测试 PASS（4.681s），TestSmokeWriteRead 也 PASS。
- 本机 Windows 对比基准（keys=256, reads=1000, clients=16, warmup=0, rounds=2, election-ms=1000，因 Windows fsync 极慢而调大选举超时）：starter rps=58.7 / p99=379613.5us / alloc=10238.0B；candidate rps=21826.6 / p99=1868.0us / alloc=2431.0B；gain=371.560x，p99 ratio=0.0049，alloc ratio=0.2374。
- 候选全量规模运行（keys=4096, reads=24000, clients=16）：约 20.4k rps、alloc 约 2.35KB/read。最终版本候选复测（keys=256, reads=4000, clients=16, rounds=2）：约 19.7k–22.8k rps、alloc 约 2.39–2.42KB/read，无错误。

3. 剩余风险与未完成项
- 本机无 gcc，且按 CGO_ENABLED=0，执行 go test -race ./internal/engine/ 报 “-race requires cgo”，故本地未完成竞态检测；已人工检查锁序与共享字段（readQueue 由 readMu 保护，所有共识状态访问持 n.mu，ReadIndex 计算仅持锁读取），需在隐藏 Linux 环境用 -race 复核。
- Windows 上 starter 自身在 fsync 负载下偶发 timeout/not_leader，最终再次跑 starter 对比未完整成功；上述成功对比轮次取自同一候选实现（之后仅在 probe 请求中补充 ReadIndex 字段，不改变性能路径），最终候选自身复测稳定。真实 Linux 容器性能未在本机测得。

4. 合规确认
- 仅读取/修改沙箱目录内文件；实际源码改动仅限 environment/internal/engine/ 下 engine.go、raft.go、read.go、read_test.go。
- 未访问网络；未执行 git commit（沙箱内无 .git）；临时构建/缓存目录 .tmp 已删除，沙箱根目录仅剩 instruction.md 与 environment/。
