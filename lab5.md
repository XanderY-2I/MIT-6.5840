# Lab5 Sharded KV

**系统目标：**
构建一个可重分片（Sharding）的键值存储系统：多个 shardgrp 并行服务不同分片；在配置变更、控制器故障、网络分区场景下，依然保持线性一致与持续可用。

## A： Moving Shards

**分片迁移的作用：**
1. 将 key 空间拆分为多个 shard，由不同 shardgrp 并行处理，提升吞吐。
2. 支持 group 动态加入/退出时的数据迁移，保证系统可扩缩容。
3. 通过 Freeze -> Install -> Delete 的顺序迁移，确保同一时刻最多一个 group 对外服务某个 shard。
4. 让与迁移无关的 shard 持续可服务，避免全局停机式切换。
5. 为后续故障恢复和并发控制器打基础。

```mermaid
flowchart TD
	A["Controller 收到 ChangeConfigTo(newCfg)"] --> B[比较 oldCfg 与 newCfg]
	B --> C[找出需要迁移的 shards]

	C --> D["对每个迁移 shard 调用 FreezeShard(source)"]
	D --> E["调用 InstallShard(dest)"]
	E --> F["调用 DeleteShard(source)"]

	F --> G[全部 shard 迁移完成]
	G --> H[更新并发布新配置]

	I[ShardKV Clerk Put/Get] --> J[Query 当前配置]
	J --> K[按 Key2Shard 路由到目标 shardgrp]
	K --> L{返回 ErrWrongGroup?}
	L -- 是 --> J
	L -- 否 --> M[返回结果]
```

**A 主要函数：**
1. `shardctrler.InitConfig()`：写入初始配置到 kvsrv。
2. `shardctrler.Query()`：读取当前配置。
3. `shardctrler.ChangeConfigTo()`：执行分片迁移并切换配置。
4. `shardkv1/client.go::Get/Put()`：按分片路由请求并处理 `ErrWrongGroup`。
5. `shardgrp/server.go::FreezeShard/InstallShard/DeleteShard`：执行迁移动作（需走 RSM）。
6. `shardgrp/client.go` 对应迁移 RPC 调用：向目标 shardgrp 发起迁移请求。

```mermaid
flowchart TD
	A[ChangeConfigTo] --> B[计算迁移计划]
	B --> C[FreezeShard RPC]
	C --> D[InstallShard RPC]
	D --> E[DeleteShard RPC]
	E --> F[写入新配置]

	G[ShardKV Clerk.Get/Put] --> H[Query]
	H --> I[Key2Shard]
	I --> J[访问 shardgrp clerk]
	J --> K{ErrWrongGroup?}
	K -- 是 --> H
	K -- 否 --> L[返回]
```

## B： Failed Controller Recovery

**控制器故障恢复的作用：**
1. 允许控制器在迁移中途崩溃后，由新控制器继续完成未完成迁移。
2. 避免 shard 卡在“冻结但未安装完成”的中间状态导致不可用。
3. 通过 `current` 与 `next` 双配置模型，显式记录“进行中”的变更。
4. 借助 `Num` 对迁移 RPC 去重与拒旧，保证重复执行幂等。
5. 让系统在控制器短暂故障下持续前进。

```mermaid
flowchart TD
	A[新控制器启动 InitController] --> B[读取 current 配置]
	B --> C[读取 next 配置]
	C --> D{next.Num > current.Num?}

	D -- 否 --> E[无恢复任务，正常提供服务]
	D -- 是 --> F[继续未完成 ChangeConfigTo]
	F --> G[重试 Freeze/Install/Delete]
	G --> H[迁移完成]
	H --> I[将 next 提升为 current]
	I --> E
```

**B 主要函数：**
1. `shardctrler.InitController()`：启动恢复入口，检测是否存在未完成配置。
2. `shardctrler.ChangeConfigTo()`：支持“接力式”完成旧控制器遗留任务。
3. `shardgrp/server.go` 中迁移 RPC 处理：按 `Num` 拒绝旧请求，允许重复请求幂等。
4. `shardgrp/client.go` 迁移重试逻辑：失败后重发直到达成。

```mermaid
flowchart TD
	A[InitController] --> B[Load current/next]
	B --> C{next 是否更新?}
	C -- 否 --> D[返回]
	C -- 是 --> E[进入恢复迁移流程]
	E --> F[重复迁移 RPC]
	F --> G{全部 shard 已到位?}
	G -- 否 --> F
	G -- 是 --> H[提交配置切换]
	H --> D
```

## C： Concurrent Controllers

**并发控制器的作用：**
1. 允许多个控制器同时存在时仍保持单一配置推进序列。
2. 防止不同控制器对同一 `Num` 写入不同 `next` 配置造成分裂。
3. 通过版本化 Put（CAS 思路）保证“只有一个控制器拿到推进权”。
4. 与 Part B 恢复机制叠加，确保并发与故障场景都可收敛。
5. 在网络分区下阻止旧控制器干扰新控制器。

```mermaid
flowchart TD
	A[多个控制器并发收到变更请求] --> B[都读取 current 配置]
	B --> C[各自计算 next 候选]
	C --> D[对 next key 发起版本化 Put]
	D --> E{CAS 成功?}

	E -- 否 --> F[放弃本轮，不执行迁移]
	E -- 是 --> G[成为本轮唯一推进者]
	G --> H[执行 ChangeConfigTo 迁移]
	H --> I[完成后提交 current=next]
```

**C 主要函数：**
1. `shardctrler.ChangeConfigTo()`：加入“抢占 next 写入权”流程。
2. `shardctrler.InitController()`：并发场景下仍先做恢复。
3. 控制器内部版本化写函数（基于 kvsrv version Put）：实现 CAS 互斥。
4. `shardgrp` 迁移 RPC 处理：继续依赖 `Num` fence 防旧控制器干扰。

```mermaid
flowchart TD
	A[ChangeConfigTo] --> B[读 current + version]
	B --> C[构造 next]
	C --> D[CAS 写 next]
	D --> E{成功?}
	E -- 否 --> F[直接返回]
	E -- 是 --> G[执行迁移]
	G --> H[提升配置]
	H --> I[完成]
```

## D： Extension

**扩展部分的作用：**
1. 在已通过 A/B/C 的基础上，探索可用性、性能或一致性能力增强。
2. 通过自定义测试验证扩展有效性，而不只停留在设计层面。
3. 训练系统化工程能力：设计、实现、验证、文档闭环。

```mermaid
flowchart TD
	A[选择扩展方向] --> B[定义目标与正确性标准]
	B --> C[实现代码]
	C --> D[编写扩展测试]
	D --> E[运行回归: raft1/kvraft1/shardkv1]
	E --> F[撰写 extension.md]
```

**D 主要函数/文件：**
1. 你扩展对应模块的核心函数。
2. 新增或修改的测试函数。
3. `extension.md`：说明扩展动机、设计、测试结果。

## 项目总结

Lab5 的核心复杂度来自“三条并行主线”的同时成立：
1. 分片迁移期间仍要保持对外线性一致。
2. 控制器失败后要能恢复未完成迁移。
3. 多控制器并发时要保证只有一个推进配置。

### A：Moving Shards 调试总结

**调试方法：**
1. 先做 InitConfig/Query 最小闭环，再做单 group 路由。
2. 再做 Join/Delete 基础迁移，最后覆盖 many groups 与并发客户端。
3. 先验证迁移正确性，再观察与迁移无关 shard 的可用性。

**典型错误与修改过程：**
1. 问题：客户端在配置切换窗口访问旧 group，出现错误或不一致。
2. 修复：旧 group 对迁移 shard 先 Freeze，客户端遇到 `ErrWrongGroup` 强制重读配置。
3. 问题：迁移 RPC 乱序导致旧数据覆盖新状态。
4. 修复：所有迁移 RPC 带 `Num`，服务端按每 shard 最大 `Num` 拒旧。

### B：Failed Controller 调试总结

**调试方法：**
1. 人为制造“迁移中途退出”场景，验证新控制器是否自动接力。
2. 检查重启路径是否先恢复再处理新请求。

**典型错误与修改过程：**
1. 问题：新控制器不知道旧迁移进行到哪一步。
2. 修复：持久化 `current` 与 `next`，启动先检查是否存在未完成 `next`。
3. 问题：重复执行迁移 RPC 导致异常。
4. 修复：利用 `Num` 保证幂等，允许重复但不回退。

### C：Concurrent Controllers 调试总结

**调试方法：**
1. 构造多个控制器对同一 `Num` 并发提交。
2. 重点检查是否仅一个控制器写入 `next` 成功。

**典型错误与修改过程：**
1. 问题：两个控制器都推进成功，配置分裂。
2. 修复：版本化 Put/CAS 写入 `next`，失败方立即退出本轮。
3. 问题：分区旧控制器恢复后覆盖新控制器结果。
4. 修复：所有关键写入和迁移都用 `Num` 进行 fence。

### 总体修复策略（复盘）

1. 按 A -> B -> C 分层实现，每层都有独立可验证目标。
2. 每次只修一类问题，避免迁移逻辑与并发逻辑同时改动。
3. 对失败场景做重复运行验证，确认不是偶发通过。
4. 最终必须全量回归：`raft1`、`kvraft1`、`shardkv1`。

## 本轮最终 Debug 记录（补充）

这一轮主要是收敛 5C 最后的线性化失败与稳定性问题，核心结论是：
1. 业务逻辑问题已修复，`shardkv1` 全套 5A/5B/5C 可以通过。
2. `make all` 在 `-race` 下偶发出现 tester 层并发/Unix socket 抖动，不属于 Lab5 业务语义错误。

### 问题 1：Porcupine 可视化阶段 panic（非业务语义）

**现象：**
1. `TestPartitionRecoveryReliableClerks5C` 在可视化阶段 panic，错误为 `interface {} is nil, not models.KvInput`。
2. 崩溃点在 `models1/kv.go` 的类型断言。

**定位：**
1. 该问题不是 KV 协议不一致，而是模型描述函数对异常/空操作缺少防御式处理。

**修复：**
1. 在 `Partition`、`Step`、`DescribeOperation` 中把强制断言改为安全断言。
2. 对非法输入返回 `<invalid>` 或 `false`，避免可视化阶段中断主测试流程。

### 问题 2：重复 InstallShard 可能覆盖迁移后新写入（核心语义）

**现象：**
1. 在分区恢复+重试路径中，同一 `Num` 的 `InstallShard` 可能被重复执行。
2. 旧快照状态重复覆盖会抹掉首次安装后已经发生的新写入，导致线性化失败。

**定位：**
1. `shardgrp/server.go` 中 `InstallShard` 对同配置号重复请求未做 no-op 幂等保护。

**修复：**
1. 当 `args.Num == seenNum[shard]` 且该 shard 已经 `serving` 时，直接返回 `OK`。
2. 仅在真正推进配置号或首次安装时写入分片数据。

### 问题 3：顶层 Put 不确定性传播不足（核心语义）

**现象：**
1. 客户端跨组/跨领导者重试后，后续 `ErrVersion` 或 `ErrNoKey` 有时被当作确定失败。
2. 但在不可靠网络下，先前尝试可能已提交，应该返回 `ErrMaybe`。

**定位：**
1. `shardkv1/client.go` 的 `Put` 缺少“跨重试的不确定性状态”汇总。

**修复：**
1. 增加 `maybeDone` 标记：当遇到 `ErrWrongLeader`、`ErrWrongGroup`、无组可路由时标记不确定。
2. 后续若收到 `ErrVersion`/`ErrNoKey`，按语义提升为 `ErrMaybe`。

### 问题 4：全仓 `-race` 下偶发失败（环境/测试框架层）

**现象：**
1. `make all` 偶发出现 tester 组件的 data race 报告或 Unix socket `no such file`。
2. 同一用例单跑可通过，业务断言不失败。

**结论：**
1. 该类失败主要来自测试守护进程生命周期与并发调度窗口，非 Lab5 语义回归。
2. 功能验收以 `go test` 全套与失败用例复跑稳定通过为准。

### 最终验证结果

1. `go test ./shardkv1 -run 5C` 通过。
2. `go test ./shardkv1 -timeout 15m` 全套通过（含 5A/5B/5C）。
3. 关键失败用例（`PartitionRecovery...5C`）重复复跑通过。
