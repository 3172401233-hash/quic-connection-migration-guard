# QUIC Connection Migration Guard

这个项目用 Python 标准库实现一个面向“连续路径迁移 + 服务器滚动重启 + 多工作进程并发”的连接迁移权威守卫，并附带确定性混沌仿真、回归测试和 SLA 验收报告。它不是完整 QUIC 协议栈；网络传输由离散事件仿真驱动，但代次围栏、单权威状态、幂等提交、流重组、流控门控、可靠重传和缓冲记账都按真实服务边界实现，可作为 QUIC/UDP 适配层中的核心状态机。

## 运行

一键执行编译、12 个单元/端到端/跨进程测试和完整验收：

```bash
./run_checks.sh
```

只运行完整验收并写入报告：

```bash
python3 validate.py
```

快速验收：

```bash
python3 validate.py --quick
```

只运行测试：

```bash
python3 -m unittest discover -s tests -v
```

完整报告默认写入 `artifacts/quic-migration-guard-report.json`；快速报告可通过 `--report-path` 指定。任一正确性或 SLA 门限失败时，`validate.py` 返回非零退出码。

## 解决的故障

题目中的故障链被显式建模为确定性剧本：

1. 第一次迁移 `migration-1/path-1` 尚未完成，客户端又发起 `migration-2/path-2`。
2. 旧迁移确认、旧路径 ACK 和携带巨大窗口额度的旧 `WindowCredit` 延迟到达。
3. 服务器两个工作进程先后滚动重启，新进程从检查点恢复连接代次、流偏移、重传台账和幂等记录。
4. 同一报文被不同 worker 并发处理，并注入重复报文、乱序、丢包、重复线拷贝和失效路径黑洞。
5. 新密钥代次与旧帧重传计数交错，触发重复帧、缺口、窗口冻结和失效路径无效重传。

## 核心不变量

- **单一权威状态**：每个 `connection_id` 的迁移序列、CID 代次、密钥代次、活动路径和流控窗口只由 `ConnectionAuthority` 在可重入锁内变更。
- **代次围栏**：每个控制/确认/信用报文都携带 `authority_generation`、`cid_generation`、`migration_seq`、`key_generation`。旧迁移确认返回 `stale_migration_confirmation`，不能回滚活动路径。
- **旧 ACK 与旧流控分离**：旧路径 ACK 仍可确认旧帧并清理重传台账；但其中的 `WindowCredit` 必须匹配当前四代元组，否则计为 `stale_generation_credit`，不得扩大新连接窗口。
- **工作进程围栏**：按 `worker_id` 记录进程代次；同一 worker 的旧 epoch 消息返回 `fenced_server_epoch`。其他仍存活 worker 的正常 epoch 不受另一个 worker 重启影响。
- **Exactly-once 应用提交**：报文 ID 去重、重组器偏移/摘要去重和 `ExactlyOnceCommitLog` 三重保证；重复帧被吸收，冲突重放被计数并拒绝。
- **连续流交付**：`StreamReassembler` 只按 stream offset 连续交付；乱序帧进入有界 pending 区间，缺口未补齐前不会提交应用。
- **重启恢复**：`ConnectionAuthority.checkpoint()` 保存路径、流控、可靠性台账、报文幂等键、生产流偏移、迁移记录和恢复事件；`ConnectionAuthority.restore()` 后继续处理未完成流。
- **失效路径熔断**：路径达到连续超时阈值或导演注入黑洞后进入 `FAILED`；重传调度始终选择当前活动/已验证路径，并断言失败时间之后该路径重传数为 0。
- **有界缓冲**：重排字节、在途重传字节和按路径统计的缓冲进入 `BufferMeter`，总预算为 `4 MiB`；重组器自身还有单流上限。

## 代码结构

- `quic_migration_guard/model.py`：路径状态、四代元组、帧、数据报、ACK、窗口信用、迁移请求/确认。
- `quic_migration_guard/flow.py`：连接/流发送窗口和单调信用校验。
- `quic_migration_guard/reassembly.py`：连续偏移重组、重复/冲突检测和缓冲计数。
- `quic_migration_guard/reliability.py`：帧级发送历史、重传计数、SACK 缺口快速重传、RTO 和检查点。
- `quic_migration_guard/authority.py`：锁保护的权威状态机、幂等缓存、提交日志、worker 围栏、迁移激活和检查点恢复。
- `quic_migration_guard/metrics.py`：分位数、线程安全计数器和缓冲监控。
- `quic_migration_guard/simulator.py`：虚拟时钟、网络丢包/乱序/重复、客户端接收/ACK/迁移、服务器 worker/滚动重启、混沌剧本、恢复套件、性能基准和并发压力。
- `quic_migration_guard/acceptance.py`：汇总全部检查和 SLA 门限。
- `quic_migration_guard/process_commit.py`：基于 SQLite 主键的跨工作进程 exactly-once 提交边界。
- `validate.py`：CLI 与 JSON 报告入口。
- `tests/test_guard.py`：代次、窗口、重组、重启、线程并发、多进程提交和端到端回归。

## 验收门限与本轮结果

当前默认种子 `76301`、完整模式（`./run_checks.sh` 或 `python3 validate.py`）在本环境通过 12 个单元/集成/跨进程测试和 13 项验收检查：

- 连续两次迁移 + 两次 worker 滚动重启后，叙事场景最大恢复时间约 `0.087s`，低于 `3s` 门限。
- 80 个随机紧凑故障 episode 全部完成且载荷逐字节校验通过：`80/80 = 100%`，高于 `95%` 要求；最大恢复时间 `0.088s`，P95 `0.050s`。
- 5 轮配对迁移/重启性能基准（每轮 1 MiB 长流）吞吐比率中位数 `1.0032`、最差 `0.9957`，均高于 `0.75`。
- P99 端到端帧延迟比率中位数 `1.0001`、最差 `1.0008`，满足增加不超过 `15%`。
- 随机恢复套件注入 `254` 个丢弃、`1356` 次乱序事件、`102` 个线重复副本和 `6399` 次重传；冲突重放为 `0`，缓冲高水位 `407,552` 字节，低于 `4,194,304` 字节预算。
- 8 worker × 250 个唯一帧、每帧双投递的并发压力中，`2000/2000` 应用帧只提交一次，吸收 `2000` 个重复数据报，错误数为 `0`。
- 4 个 fork 工作进程对 100 个提交键各重复两次的跨进程测试中，SQLite 主键边界只允许 `100/100` 个唯一提交，其余 `700` 次重复全部被拒绝。
- 叙事剧本中旧窗口信用被拒绝 `44` 次（含正常代次传播中的过期信用），旧迁移确认被拒绝 `2` 次，旧 worker epoch 被围栏 `1` 次，重复数据报去重 `2` 次；两条失效路径在失败后均无重传。

报告中的虚拟时间用于确定性 SLA 测量；并发压力使用真实线程和屏障，验证锁与幂等语义。接入真实 QUIC 实现时，应把 `Datagram`/`StreamFrame` 映射到实际 QUIC 包和流帧，并把 `ConnectionAuthority` 放在每个连接的 leader/共享权威层之后。
