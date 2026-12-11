# kubelet-pod-in-place-resize-validator

面向 Kubernetes Pod 原地调整 CPU/内存的确定性代次事务校验器。它把题目中的
kubelet 重启、cgroup 管理器更新、sidecar 延迟扩容、checkpoint 回放、调度器
request 视图和节点容量台账建模为可重复的离散事件系统，并同时提供：

- 安全协调器：所有容器、cgroup、调度视图、checkpoint 和节点容量收敛到同一个
  单调资源代次；
- 失败恢复：任一容器最终失败时，把所有已修改容器回滚到上一可运行配置，并分配
  更高的恢复代次，旧 checkpoint/旧命令不能重新激活失败目标；
- 容量闸门：resize 期间用 `max(old_request, target_request)` 持有单份容量，
  提交前不释放缩容空间，任何事件边界都不出现旧新 reservation 并存或节点超卖；
- 负对照：`naive.py` 故意复现主容器先生效、sidecar 仍旧、checkpoint 回退、
  调度器提前按新 request 接纳 burst Pod 和节点内存压力；
- SLO 战役：默认 1000 次确定性 resize，注入瞬时失败、重试、重启和 6 次不可恢复
  故障，统计全容器成功率、模拟时延、不变量、内存上限和未受影响 Pod 状态。

本项目是纯 Python 标准库的本地参考模型，不连接真实 API server、kubelet 或
cgroup。它验证状态机、 fencing、容量记账和验收方法；生产移植要点见文末。

## 运行

```bash
bash run_checks.sh
```

该命令依次执行：

```bash
python3 -m compileall -q pod_resize_validator tests
python3 -m unittest discover -s tests -p 'test_*.py' -v
python3 run_acceptance.py --output artifacts/pod-resize-acceptance.json --strict
python3 -m pod_resize_validator --quick --output artifacts/pod-resize-quick.json
```

也可以单独运行：

```bash
python3 -m unittest discover -s tests -v
python3 run_acceptance.py --quick --output artifacts/quick.json
python3 run_acceptance.py --output artifacts/pod-resize-acceptance.json --strict
```

最新完整报告位于 `artifacts/pod-resize-acceptance.json`。`--strict` 会在任一
契约失败时返回非零退出码。

## 核心不变量

1. **一个 Pod 一次 resize 只有一个完整目标代次。**
   `PodGeneration` 包含所有容器的 `requests`/`limits`、规范 JSON 哈希、单调
   `seq` 和 fencing token。请求必须覆盖 Pod 的全部容器；漏掉 sidecar 会直接拒绝。

2. **所有容器读回成功后才提交。**
   每个容器命令携带相同的 `(pod_id, generation_seq, fence_token)`。cgroup 运行时
   按代次序号拒绝迟到旧命令；更新后必须读回匹配的资源和代次。瞬时错误按有界
   次数退避重试。

3. **容量只保留一份当前/暂存占用。**
   `NodeCapacityLedger` 对每个 `(node, pod)` 只有一条 reservation：
   - 普通调度直接按 request 入账；
   - resize 准备时把 reservation 改为 `RESIZE_HOLD`，入账值为
     `max(old_request, target_request)`；
   - 全部容器收敛后原地提交为 target；
   - 失败或重启未提交时回滚为上一可运行 request，并使用新的 recovery seq。

   因此缩容时不会提前把释放的容量交给另一个 Pod；扩容时也不会先删旧账再建新账。
   每次变更后执行 `audit()`，检查每节点
   `sum(accounted) <= allocatable` 和重复 reservation。

4. **checkpoint 是提交边界，不是可盲目覆盖的旧快照。**
   `CheckpointRecord` 带单调 `checkpoint_version`、代次、阶段、完整 manifest、
   容器代次和 SHA-256 checksum；落盘使用临时文件、`fsync` 和原子 `rename`。
   恢复规则：
   - `CANDIDATE_PREPARED`/`UPDATES_IN_PROGRESS`：候选代次尚未提交，执行回滚到
     checkpoint 中的 last-runnable manifest，并写更高版本的 recovery checkpoint；
   - `COMMITTED`：候选已成为提交点，按 checkpoint 对账 cgroup、scheduler 和容量
     台账，补齐漂移；
   - `ROLLBACK_COMMITTED`/`RECOVERED_ROLLBACK`：只对账到当前可运行代次。

   版本更旧的 checkpoint 重放会抛 `GenerationFenceRejected`；序号更低的迟到
   cgroup 命令会被 `CgroupRuntime` 标记为 `fence_rejected`。

5. **失败恢复产生新代次，而不是复活旧序号。**
   回滚使用与上一可运行配置相同的资源值，但分配更高的 `recovery_seq` 和新
   fence token。这样“恢复旧资源”和“重新激活失败的目标代次”是两件事：资源
   配置回到已知良好值，代次指针永远单调向前。

6. **资源记录有固定上限。**
   四类指定记录分别使用带条目数和估算字节上限的容器：

   | 记录族 | 默认条目上限 | 字节上限 |
   | --- | ---: | ---: |
   | Pod 资源记录 `pod_resource_records` | 256 / Pod 数 128 | 512 KiB |
   | 等待更新 `pending_update_records` | 512 | 192 KiB |
   | checkpoint `checkpoints` | 384 | 512 KiB |
   | 节点容量记录/历史 | 768 | 384 KiB |

   另有 cgroup 回执 LRU（1024 条 / 192 KiB）和审计事件环（6000 条 / 768 KiB）。
   环和 LRU 在超限时淘汰最旧记录；报告记录 `used_bytes/peak_bytes/evicted`。
   这里的字节数是结构化元数据的保守估算，不是进程 RSS；生产实现还应对对象池、
   watch 缓存和日志队列设置真实内存/数量边界。

7. **未受影响 Pod 不参与事务。**
   战役中固定运行 12 个背景 Pod，每个迭代读回全部容器 cgroup、scheduler 和容量
   视图；它们的代次和资源始终保持初始值。

## 事故剧本与数字对照

`scenario.run_incident_scenario()` 使用一个 16 GiB / 12 CPU 节点：

- `web/app` 与 `web/sidecar` 初始 request 合计 `2500m CPU / 5120 MiB memory`；
- 四个未受影响 Pod 合计 `5500m / 9728 MiB`；
- 目标缩容代次合计 `2000m / 2816 MiB`；
- 负对照中调度器提前采用新 request，认为剩余 `3840 MiB`，接纳
  `burst`（`500m / 3072 MiB`）后调度账为 `8000m / 15616 MiB`，看似不超；
- 但运行时/checkpoint 仍回到旧 `web` 占用，实际记账为
  `9728 + 5120 + 3072 = 17920 MiB`，超出 `16384 MiB` 共 `1536 MiB`。

安全路径在候选未提交、kubelet 重启和主容器已生效但 sidecar 未完成时，先回滚到
旧完整代次；此时容量 hold 仍为旧 `5120 MiB`，`burst` 准入被拒绝。恢复后重试
完整新代次并验证全部视图，节点预留降到 `12544 MiB`，随后才允许 `burst` 注册；
最终 `15616 MiB <= 16384 MiB`，无压力和不变量违规。

`run_rollback_restart_drill()` 还会：

- 注入 sidecar 三次持续失败，验证主容器和 sidecar 全部回滚；
- 将 checkpoint 原子写入临时 JSON 文件；
- 用共享 cgroup/容量状态和新的 `ResizeCoordinator` 模拟 kubelet 重启；
- 验证恢复后的收敛、旧 checkpoint 重放拒绝和迟到候选命令 fence 拒绝。

## 最新验收结果

以下结果来自当前环境执行 `bash run_checks.sh` 生成的
`artifacts/pod-resize-acceptance.json`：

- `python -m unittest`：22/22 通过。
- 完整战役：1000 个 resize intent，994 个最终全容器切换成功，成功率
  `0.994`，高于 `0.99` 门禁。
- 6 个确定性不可恢复 sidecar 故障全部安全回滚；44 次重启中断均先恢复到
  last-runnable，再重试成功；84 次瞬时失败在事务内重试成功。
- 成功端到端模拟时延最大值 `0.109s`；所有 outcome（含回滚/重试）最大值
  `0.248s`，均低于 `2s`。
- 12 个未受影响 Pod、18,000 次容器检查，背景问题数为 0。
- campaign 不变量违规、重复超卖事件、2 秒超时和内存上限违规均为 0。
- 事故安全回放、回滚+checkpoint 重启演练和朴素负对照全部通过；负对照稳定复现
  `DUPLICATE_CAPACITY_RECORD`、`WRONG_ADMISSION_VIEW_DIVERGENCE` 和
  `NODE_MEMORY_PRESSURE`。

Quick 模式使用 120 次战役和 1 个终端故障，成功率 `119/120 = 99.1667%`，适合
快速回归。

## 代码结构

| 路径 | 职责 |
| --- | --- |
| `pod_resize_validator/units.py` | CPU millicores/内存字节、Request/Limit、规范化哈希 |
| `pod_resize_validator/models.py` | 代次、事务、更新命令/回执、checkpoint、容量 reservation、结果模型 |
| `pod_resize_validator/bounded.py` | 固定条目/字节上限的 Map、Ring、LRU Map 和字节估算 |
| `pod_resize_validator/capacity.py` | 节点可分配容量、单 reservation、resize hold、提交/回滚和超卖审计 |
| `pod_resize_validator/cgroup.py` | 带代次 fence、幂等回执和读回验证的 cgroup 运行时模型 |
| `pod_resize_validator/checkpoint.py` | 校验和、有界历史、临时文件+fsync+rename 的 checkpoint store |
| `pod_resize_validator/coordinator.py` | 完整代次事务、并行事件调度、重试、提交/回滚、重启恢复和收敛审计 |
| `pod_resize_validator/campaign.py` | 1000 次确定性混沌战役、SLO 统计和内存/背景 Pod 检查 |
| `pod_resize_validator/scenario.py` | 题目事故回放和失败回滚+文件重启演练 |
| `pod_resize_validator/naive.py` | 故意不安全的负对照和事故数字复现 |
| `pod_resize_validator/acceptance.py` | 汇总所有契约、写 JSON 报告和 CLI |
| `tests/` | 22 个 `unittest`，覆盖边界、容量、事务、恢复、CLI 和 SLO |

## 编程示例

```python
from pod_resize_validator import (
    ResizeCoordinator,
    ResizeRequest,
    ValidatorConfig,
)
from pod_resize_validator.models import FaultScript, ContainerFault
from pod_resize_validator.units import ResourceSpec, mib

config = ValidatorConfig(deadline_seconds=2.0, campaign_count=1000)
coordinator = ResizeCoordinator(config)
coordinator.register_node("node-a", ResourceSpec(12_000, mib(16_384)))

profiles = {
    "app": ...,          # ContainerResources(requests=..., limits=...)
    "sidecar": ...,
}
coordinator.register_pod("web", "node-a", profiles)

request = ResizeRequest(
    request_id="resize-1",
    pod_id="web",
    target_profiles=target_profiles,
    created_at=coordinator.clock.now,
    base_seq=1,
)
outcome = coordinator.resize(request)
print(outcome.status, outcome.duration_s, coordinator.verify_convergence("web"))
```

故障剧本可以注入容器失败、重试次数、额外时延和中途 kubelet 重启：

```python
script = FaultScript(
    faults={"sidecar": ContainerFault(fail_attempts=1, latency_s=0.02)},
    restart_at_s=0.05,
    max_attempts=3,
)
outcome = coordinator.resize(request, script)
```

## 生产移植边界

该仓库验证的是可移植的代次所有权和验收方法，不声称已在真实 kubelet 中修改或
测试。落到生产集群时还需要：

- 使用 API server 的 resource version/resize status 做乐观并发和请求去重；
- kubelet 与 cgroup manager 之间使用可恢复的异步任务、回执和 read-back 校验；
- checkpoint/WAL 放到可靠存储并保证 `fsync`、原子 rename、损坏检测和启动恢复；
- 节点容量台账与 scheduler cache、Node `Status.Allocatable` 和实际 cgroup
  记账对账，resize 期间保留保守容量 hold；
- 真实测量 cgroup v2 `cpu.max`/`memory.max` 写入、热重启、容器重启策略、
  sidecar 生命周期、kubelet 重启和节点压力恢复时延；
- 对 watch 事件、等待队列、checkpoint 历史、回执、日志和缓存设置真实数量与
  RSS 上限，并在混沌环境中重复 99% 成功率和 P99/尾延迟测试。

真实系统仍应把本仓库的 `verify_convergence()` 不变量映射为节点控制器的周期
审计和告警：任一 Pod 的容器代次、checkpoint 指针、scheduler request 和节点
reservation 不一致时，必须停止对外宣告完成并进入回滚/修复流程。
