# Lease Churn + Leader Change Slowdown Analysis

## 背景

观察到 etcd 集群在一段时间内处理变慢，但磁盘吞吐和网络吞吐看起来都没有达到瓶颈。Grafana 图里重点现象集中在大约 `03:40-04:20`：

- `MVCC Total Put Size Growth` 突增，从平时十几 KiB 拉到 70+ KiB。
- `MVCC Operations` 在异常窗口里先明显下降，之后恢复。
- `Raft term` 连续跳变，说明发生了 leader/term 抖动。
- `Lease Operations` 同期暴涨，grant 接近 390 ops/s，revoke 接近 230 ops/s。
- backend commit rate 同期暴涨。
- `99% Handle transactions duration` 顶到约 2s。
- `99% Peer round trip time seconds` 同期打到 3s+。
- `MVCC DB total size` 基本稳定，说明不是 DB 文件持续膨胀造成的空间瓶颈。

初步结论：这更像是 **lease grant/revoke churn + leader change 触发 lessor Demote/Promote + backend commit 放大**，导致 apply/transaction 路径被串行锁和 raft 等待拖慢，而不是磁盘/网络吞吐打满。

## 代码路径分析

### 1. Lease 锁为什么能影响 Raft 流程

lease 锁不直接参与 Raft 共识算法，但它卡在 etcd 集成 Raft 的两个关键路径上。

第一条路径是 leader 变化时，Raft ready handler 会同步调用 `lessor.Demote()`：

- `server/etcdserver/raft.go`: `rh.updateLeadership(newLeader)`
- `server/etcdserver/server.go`: `updateLeadership` 里旧 leader / follower 分支调用 `s.lessor.Demote()`
- `server/lease/lessor.go`: `Demote()` 持有 `le.mu.Lock()`，遍历所有 lease，把 expiry 置为 forever，并清理 checkpoint heap / expired notifier

如果这时有大量 `Grant/Revoke/Attach/Detach/Checkpoint` 正在争抢 `le.mu`，Raft ready loop 会卡在 updateLeadership 上。这个 loop 卡住后，Ready 处理、消息发送、read state、apply 投递都会延迟。

第二条路径是 apply 反压 Raft loop：

- `raftNode.applyc` 是无缓冲 channel。
- Raft loop 每个 Ready 都会向 `applyc` 投递 committed entries。
- apply 侧如果被 lease 操作、backend commit、txn compare 或 lessor Promote 拖慢，Raft loop 会被 `applyc <- ap` 反压。

因此它不是“lease 锁改变 Raft 算法”，而是 **lease 锁阻塞了 etcd 的 Raft ready/apply 工程路径**。

### 2. Leader 切换会触发 lessor Promote

新 leader apply noop entry 后，会调用：

```go
if len(e.Data) == 0 {
    if s.isLeader() {
        s.lessor.Promote(s.Cfg.ElectionTimeout())
    }
}
```

`Promote()` 会：

- 持有 `le.mu.Lock()`
- 遍历所有 lease，刷新 expiry
- 注册到 `leaseExpiredNotifier`
- 调度 checkpoint
- 如果 lease 数量超过 `leaseRevokeRate`，还会复制并排序所有 lease，属于 O(N log N)

lease 数量大时，这是一段明显的长锁路径。leader 抖动时它会被重复触发。

### 3. Lease grant/revoke 会放大 MVCC 和 backend 写入

`Grant()` 路径：

- 持有 `le.mu.Lock()`
- 写入 `leaseMap`
- `persistTo(le.b)` 写 backend
- primary 时注册过期堆和 checkpoint

`Revoke()` 路径：

- 找到 lease
- 取出 lease 下所有 key
- 排序 keys，保证各节点删除顺序一致
- 逐个 `DeleteRange`
- 删除 lease bucket 记录
- `txn.End()`

这解释了图里同时出现：

- lease grant/revoke spike
- MVCC put/delete 增加
- backend commit rate 增加
- handle transaction p99 增大

### 4. MVCC put size growth 的含义

每次 Put 都会完整写入新的 revision，不是覆盖旧值：

- 构造 `mvccpb.KeyValue`
- marshal 成 bytes
- `UnsafeSeqPut(buckets.Key, revisionBytes, marshaledKV)`
- 更新内存 index
- 如果带 lease，还会 Detach/Attach lease item

所以大量带 lease 的 Put/Revoke 会造成 MVCC 写放大。DB total size 没明显增长，不代表写路径没压力；短时间内 commit 频率、marshal、index 更新、bbolt tx commit 都会变重。

## 本地 E2E 复现

新增测试：

```text
tests/e2e/lease_raft_repro_test.go
```

测试默认跳过，避免污染正常 CI。需要显式设置：

```bash
cd /Users/nolouch/program/go/etcd/tests

ETCD_E2E_REPRO_LEASE_RAFT=1 \
GOTOOLCHAIN=local GOCACHE=/tmp/etcd-go-build \
/opt/homebrew/Cellar/go@1.21/1.21.13_1/libexec/bin/go test ./e2e \
  -run TestLeaseChurnLeaderMoveRepro -count=1 -v
```

测试逻辑：

1. 启动 3 节点 etcd E2E 集群，并打开 metrics endpoint。
2. 预热一批 active leases，每个 lease 绑定一个 key/value。
3. 后台持续执行：

```text
Grant -> Put with lease -> Revoke
```

4. 同时跑一个 txn probe，不断执行小事务并记录 latency。
5. 反复执行 `MoveLeader`，触发 leader change 以及 lessor Demote/Promote。
6. 抓取 before/after metrics，打印 delta 和 txn latency summary。

可调参数：

```bash
ETCD_E2E_REPRO_ACTIVE_LEASES=1500
ETCD_E2E_REPRO_CHURN_WORKERS=8
ETCD_E2E_REPRO_MOVE_ROUNDS=8
ETCD_E2E_REPRO_PAYLOAD_BYTES=4096
ETCD_E2E_REPRO_WARM_TTL=120
ETCD_E2E_REPRO_CHURN_TTL=30
ETCD_E2E_REPRO_REVOKE=true
```

## 已验证的 smoke 结果

使用很小参数跑了一次：

```bash
ETCD_E2E_REPRO_LEASE_RAFT=1 \
ETCD_E2E_REPRO_ACTIVE_LEASES=20 \
ETCD_E2E_REPRO_CHURN_WORKERS=1 \
ETCD_E2E_REPRO_MOVE_ROUNDS=1 \
ETCD_E2E_REPRO_PAYLOAD_BYTES=128 \
GOTOOLCHAIN=local GOCACHE=/tmp/etcd-go-build \
/opt/homebrew/Cellar/go@1.21/1.21.13_1/libexec/bin/go test ./e2e \
  -run TestLeaseChurnLeaderMoveRepro -count=1 -v
```

结果：

```text
metrics delta:
etcd_debugging_lease_granted_total=117
etcd_debugging_lease_revoked_total=117
etcd_debugging_mvcc_total_put_size_in_bytes=24567
etcd_mvcc_delete_total=117
etcd_mvcc_put_total=183
etcd_server_leader_changes_seen_total=3
etcd_server_proposals_applied_total=420
etcd_server_proposals_committed_total=420

txn probe latency:
samples=23
min=10.010417ms
p50=17.022708ms
p95=31.975375ms
p99=37.601042ms
max=7.000539625s
```

期间客户端日志出现：

```text
etcdserver: request timed out
```

这说明即使用很小负载，也能制造出 leader change + lease churn 下的瞬时事务延迟尖刺。

补充一次加入 peer RTT / GC 指标后的 smoke：

```text
metrics delta:
etcd_debugging_lease_granted_total=30
etcd_debugging_lease_revoked_total=27
etcd_debugging_mvcc_total_put_size_in_bytes=7041
etcd_mvcc_delete_total=27
etcd_mvcc_put_total=105
etcd_network_peer_round_trip_time_seconds_count=12
etcd_network_peer_round_trip_time_seconds_sum=0
etcd_server_leader_changes_seen_total=3
etcd_server_proposals_applied_total=165
etcd_server_proposals_committed_total=165
go_gc_duration_seconds_count=2
go_gc_duration_seconds_sum=0

derived metrics:
peer_rtt_samples=12
peer_rtt_avg=157.403µs
gc_pause_samples=2
gc_pause_avg=69.083µs
goroutines_after=296
heap_alloc_after_bytes=78139152
heap_inuse_after_bytes=84508672
gc_cpu_fraction_after=0.000819
peer_sent_failures_delta=0
peer_received_failures_delta=0

txn probe latency:
samples=27
min=7.876458ms
p50=16.168959ms
p95=39.024167ms
p99=52.922792ms
max=7.000493416s
```

这个小参数 smoke 里没有观察到 peer RTT 抬升，GC pause 也很小；它只证明指标采集链路已经可用。要观察 RTT 同步抬高，需要提高 active leases、churn workers、payload 或 move rounds。

使用默认负载并把 leader move 放大到 30 轮后，又跑了一次：

```bash
ETCD_E2E_REPRO_LEASE_RAFT=1 \
ETCD_E2E_REPRO_MOVE_ROUNDS=30 \
GOTOOLCHAIN=local GOCACHE=/tmp/etcd-go-build \
/opt/homebrew/Cellar/go@1.21/1.21.13_1/libexec/bin/go test ./e2e \
  -run TestLeaseChurnLeaderMoveRepro -count=1 -v
```

结果：

```text
metrics delta:
etcd_debugging_lease_granted_total=2901
etcd_debugging_lease_revoked_total=2837
etcd_debugging_mvcc_total_put_size_in_bytes=17702307
etcd_mvcc_delete_total=2837
etcd_mvcc_put_total=4140
etcd_network_peer_round_trip_time_seconds_count=24
etcd_network_peer_round_trip_time_seconds_sum=0
etcd_server_leader_changes_seen_total=90
etcd_server_proposals_applied_total=9968
etcd_server_proposals_committed_total=9969
go_gc_duration_seconds_count=37

derived metrics:
peer_rtt_samples=24
peer_rtt_avg=400.054µs
gc_pause_samples=37
gc_pause_avg=49.432µs
goroutines_after=391
heap_alloc_after_bytes=160811560
heap_inuse_after_bytes=174014464
gc_cpu_fraction_after=0.000309
peer_sent_failures_delta=0
peer_received_failures_delta=0

txn probe latency:
samples=436
min=215.917µs
p50=14.011334ms
p95=41.282167ms
p99=64.079833ms
max=7.001409709s
```

期间持续出现：

```text
etcdserver: request timed out
raft proposal dropped
```

这轮结论：

- 能稳定复现 leader churn + lease churn 下的 client timeout / `raft proposal dropped` / txn max 7s 尖刺。
- 本地没有复现出 peer RTT 秒级上升，`peer_rtt_avg` 只有约 400µs，peer failure 为 0。
- GC 指标很低，`gc_pause_avg` 约 49µs，`gc_cpu_fraction_after` 约 0.000309；这轮不支持“peer RTT 上升由 GC pause 直接导致”。
- 如果线上 peer RTT 同期到 3s+，更可能还叠加了线上环境的 CPU 调度、cgroup throttling、真实网络/conntrack、宿主机抖动，或者 probe handler 被进程级延迟影响。

### Revoke 对照与 p99 秒级验证

为了区分 `Grant/Put + leader move` 本身和 `Revoke/DeleteRange` 的额外影响，测试增加了开关：

```bash
ETCD_E2E_REPRO_REVOKE=false
```

同样参数下先跑无 Revoke 对照：

```bash
ETCD_E2E_REPRO_LEASE_RAFT=1 \
ETCD_E2E_REPRO_REVOKE=false \
ETCD_E2E_REPRO_MOVE_ROUNDS=30 \
GOTOOLCHAIN=local GOCACHE=/tmp/etcd-go-build \
/opt/homebrew/Cellar/go@1.21/1.21.13_1/libexec/bin/go test ./e2e \
  -run TestLeaseChurnLeaderMoveRepro -count=1 -v
```

结果：

```text
metrics delta:
etcd_debugging_lease_granted_total=4740
etcd_debugging_lease_revoked_total=0
etcd_debugging_mvcc_total_put_size_in_bytes=28580142
etcd_mvcc_delete_total=0
etcd_mvcc_put_total=6209
etcd_server_leader_changes_seen_total=90
etcd_server_proposals_applied_total=11039
etcd_server_proposals_committed_total=11040

txn probe latency:
samples=524
min=178.375µs
p50=11.816708ms
p95=38.796042ms
p99=87.012875ms
max=7.001682916s
```

同样参数下开启 Revoke：

```bash
ETCD_E2E_REPRO_LEASE_RAFT=1 \
ETCD_E2E_REPRO_REVOKE=true \
ETCD_E2E_REPRO_MOVE_ROUNDS=30 \
GOTOOLCHAIN=local GOCACHE=/tmp/etcd-go-build \
/opt/homebrew/Cellar/go@1.21/1.21.13_1/libexec/bin/go test ./e2e \
  -run TestLeaseChurnLeaderMoveRepro -count=1 -v
```

结果：

```text
metrics delta:
etcd_debugging_lease_granted_total=2415
etcd_debugging_lease_revoked_total=2343
etcd_debugging_mvcc_total_put_size_in_bytes=14520144
etcd_mvcc_delete_total=2343
etcd_mvcc_put_total=4719
etcd_server_leader_changes_seen_total=90
etcd_server_proposals_applied_total=9567
etcd_server_proposals_committed_total=9567

txn probe latency:
samples=795
min=201.541µs
p50=12.438917ms
p95=33.974708ms
p99=55.811875ms
max=7.0011825s
```

这两轮说明：在 `8 workers / 4KB payload / 30 move rounds` 下，Revoke 和无 Revoke 都能制造 timeout / `raft proposal dropped` / max 7s 尖刺，但慢样本占比不足 1%，所以 p99 仍在几十毫秒级。

继续放大 Revoke 压力：

```bash
ETCD_E2E_REPRO_LEASE_RAFT=1 \
ETCD_E2E_REPRO_REVOKE=true \
ETCD_E2E_REPRO_CHURN_WORKERS=32 \
ETCD_E2E_REPRO_MOVE_ROUNDS=30 \
ETCD_E2E_REPRO_PAYLOAD_BYTES=8192 \
GOTOOLCHAIN=local GOCACHE=/tmp/etcd-go-build \
/opt/homebrew/Cellar/go@1.21/1.21.13_1/libexec/bin/go test ./e2e \
  -run TestLeaseChurnLeaderMoveRepro -count=1 -v
```

结果：

```text
metrics delta:
etcd_debugging_lease_granted_total=6099
etcd_debugging_lease_revoked_total=5813
etcd_debugging_mvcc_total_put_size_in_bytes=72689169
etcd_mvcc_delete_total=5813
etcd_mvcc_put_total=6486
etcd_server_leader_changes_seen_total=90
etcd_server_proposals_applied_total=18488
etcd_server_proposals_committed_total=18489

derived metrics:
peer_rtt_samples=24
peer_rtt_avg=361.459µs
gc_pause_samples=50
gc_pause_avg=69.899µs
gc_cpu_fraction_after=0.000387
peer_sent_failures_delta=0
peer_received_failures_delta=0

txn probe latency:
samples=208
min=188.291µs
p50=37.943375ms
p95=83.960875ms
p99=7.000394708s
max=7.000613s
```

结论：

- p99 可以打到秒级，但需要更高 Revoke 并发和更大 payload，让超时/慢事务样本占比超过 1%。
- 在普通 `8 workers / 4KB` 负载下，p99 没到秒级，只有 max 到 7s。
- 无 Revoke 对照也会因为 leader move + Grant/Put 出现 timeout 和 max 7s，说明 leader churn 本身已经足够制造尖刺。
- Revoke 放大后，MVCC delete、lease revoke、backend 写入和 apply 压力更高，最终能把 p99 推到秒级。
- 这几轮里 peer RTT 仍未秒级，GC 也不高，因此本地 p99 秒级主要对应的是 request/raft/apply 层面抖动，不是 GC pause 或 peer RTT 直接抬升。

## 推测

从图和 smoke 结果看，比较可能的因果链是：

```text
大量 lease grant/revoke
        ↓
lessor.mu 竞争 + MVCC Put/Delete 写放大
        ↓
backend BatchTx commit 频率升高
        ↓
leader change 触发 lessor Demote/Promote
        ↓
Raft ready handler / apply loop 被阻塞或反压
        ↓
transaction handle p99 上升，peer RTT 抖动，term 连续跳变
```

其中最值得继续验证的是：

1. 异常窗口内 `committed - applied` 是否拉大。
2. `backend_commit_duration_seconds` / `wal_fsync_duration_seconds` p99 是否同步抬高。
3. lease 数量和 `Promote()` 耗时是否相关。
4. 是否有客户端在 leader change 后批量重建 session/lease。
5. 大量短 TTL lease 或批量 revoke 是否和 03:40-04:20 的峰值对齐。

## 后续验证建议

### Peer RTT 与 GC / CPU 的本地验证

`TestLeaseChurnLeaderMoveRepro` 现在额外抓取这些指标：

```text
etcd_network_peer_round_trip_time_seconds_sum
etcd_network_peer_round_trip_time_seconds_count
etcd_network_peer_sent_failures_total
etcd_network_peer_received_failures_total
go_gc_duration_seconds_sum
go_gc_duration_seconds_count
go_goroutines
go_memstats_heap_alloc_bytes
go_memstats_heap_inuse_bytes
go_memstats_gc_cpu_fraction
process_cpu_seconds_total
```

测试日志会额外打印：

```text
derived metrics:
peer_rtt_samples=...
peer_rtt_avg=...
gc_pause_samples=...
gc_pause_avg=...
process_cpu_delta=...
goroutines_after=...
heap_alloc_after_bytes=...
heap_inuse_after_bytes=...
gc_cpu_fraction_after=...
peer_sent_failures_delta=...
peer_received_failures_delta=...
```

判断方式：

- 如果 `peer_rtt_avg` 上升，同时 `peer_sent_failures_delta` / `peer_received_failures_delta` 基本为 0，说明不是明显的 peer HTTP 失败，而更像是进程内调度、handler 延迟、CPU 或 GC 抖动。
- 如果 `gc_pause_avg`、`gc_cpu_fraction_after`、`heap_alloc_after_bytes` 同步上升，说明 GC 可能参与了 RTT 抬升。
- 如果 RTT 上升但 GC 不明显，重点看 `process_cpu_delta`、goroutine 数、lease churn delta、leader changes 和 txn latency，可能是 CPU 调度/锁竞争/ready loop 卡顿，而不是 GC pause。
- 这个 E2E 只能验证同一窗口的相关性。要证明因果，需要继续加 trace/pprof，或者在 lessor `Promote/Demote/Grant/Revoke`、raft ready loop、apply loop 周围加耗时 histogram。

Prometheus 重点看：

```promql
etcd_server_proposals_committed_total - etcd_server_proposals_applied_total
rate(etcd_debugging_lease_granted_total[1m])
rate(etcd_debugging_lease_revoked_total[1m])
rate(etcd_debugging_mvcc_total_put_size_in_bytes[1m])
rate(etcd_mvcc_put_total[1m])
rate(etcd_mvcc_delete_total[1m])
rate(etcd_server_leader_changes_seen_total[5m])
histogram_quantile(0.99, rate(etcd_disk_backend_commit_duration_seconds_bucket[5m]))
histogram_quantile(0.99, rate(etcd_disk_wal_fsync_duration_seconds_bucket[5m]))
```

如果要把复现做得更确定，可以继续加两类 instrumentation：

1. 在 `lessor.Promote/Demote/Grant/Revoke/Attach/Detach` 增加耗时日志或 histogram。
2. 在 Raft ready handler 的 `updateLeadership` 前后、`applyc <- ap` 前后增加 trace 日志，确认是否发生 ready loop 阻塞或 apply 反压。
