# Lab4 KV-Raft

**系统目标：**
构建一个基于 Raft 的容错键值存储服务，对外提供线性一致的 Put/Get 语义，并在节点故障、网络分区与重启场景下保持可用性与正确性。

## A： Replicated State Machine（RSM）

**RSM 的作用：**
1. 作为 Service 与 Raft 之间的通用中间层，屏蔽业务细节。
2. 统一处理两条关键路径：Submit 发起日志复制、reader 消费 applyCh 并执行状态机。
3. 把“提交请求”和“提交结果返回”关联起来，保证调用方能拿到对应结果。
4. 在领导者切换时及时返回 ErrWrongLeader，避免调用方长时间等待错误节点。
5. 为后续 4B/4C 复用同一复制框架提供基础。

```mermaid
flowchart TD
	A[客户端请求进入服务层] --> B["服务层调用 rsm.Submit(op)"]
	B --> C["Submit 调用 raft.Start(op包装体)"]
	C --> D{当前节点是领导者?}

	D -- 否 --> E[返回 ErrWrongLeader]
	D -- 是 --> F[记录索引和请求唯一标识并等待]

	G[Raft 提交日志并投递 applyCh] --> H[rsm reader 协程读取 ApplyMsg]
	H --> I[调用状态机 DoOp 执行操作]
	I --> J{是否命中等待中的 Submit?}
	J -- 是 --> K[回填执行结果并唤醒 Submit]
	J -- 否 --> L[仅更新状态机进度]

	K --> M[Submit 返回执行结果]
	F --> N{等待期间发生领导权变化或日志错位?}
	N -- 是 --> E
	N -- 否 --> M
```

## B： Key/Value Service（No Snapshot）

**4B 的作用：**
1. 在 RSM 之上实现完整的 KV 服务与 Clerk 交互。
2. 保证 Put 的 at-most-once 语义，避免重试导致重复写入。
3. 保证 Put/Get 历史线性化，在并发请求下仍满足一致性。
4. 在错误节点、故障和分区下通过重试找到新领导者继续服务。
5. 通过“客户端重试 + 服务端去重 + 日志复制”形成端到端正确性闭环。

```mermaid
flowchart TD
	A[Clerk 发起 Put/Get] --> B[优先请求上次成功的领导者]
	B --> C{RPC 成功且非 ErrWrongLeader?}

	C -- 否 --> D[切换下一个服务器并重试]
	D --> B

	C -- 是 --> E["KVServer 调用 rsm.Submit(op)"]
	E --> F{Submit 返回 ErrWrongLeader?}
	F -- 是 --> D
	F -- 否 --> G[DoOp 应用到 kv 状态机]

	G --> H{请求是否已执行过?}
	H -- 是 --> I[返回历史结果避免重复执行]
	H -- 否 --> J[执行写入或读取并记录请求版本]

	I --> K[KVServer 返回 Clerk]
	J --> K
```

## C： Key/Value Service（With Snapshot）

**4C 的作用：**
1. 当 Raft 状态接近上限时自动触发快照，防止日志无限增长。
2. 缩短重启恢复路径，降低“全量日志重放”成本。
3. 让状态机在快照恢复后继续与日志增量一致衔接。
4. 快照中同时保存 KV 数据与去重元信息，保持语义正确。
5. 与 3D 的 InstallSnapshot 配合，保证落后副本可快速追平。

```mermaid
flowchart TD
	A["rsm 周期检查 rf.PersistBytes()"] --> B{是否接近 maxraftstate?}
	B -- 否 --> C[继续正常复制]
	B -- 是 --> D["调用 StateMachine.Snapshot()"]

	D --> E[生成快照字节流: kv数据+去重信息]
	E --> F["调用 rf.Snapshot(index, snapshot)"]
	F --> G[Raft 裁剪旧日志并持久化]

	H[节点重启] --> I["读取 persister.ReadSnapshot()"]
	I --> J{快照是否非空?}
	J -- 否 --> C
	J -- 是 --> K["调用 StateMachine.Restore(snapshot)"]
	K --> L[rsm 继续处理 applyCh 的日志与快照消息]

	M[收到 ApplyMsg.SnapshotValid] --> N[更新状态机到新快照点]
	N --> C
```

## 项目总结

Lab4 的核心难点不是单点功能，而是“复制一致性 + 故障重试 + 去重语义 + 快照恢复”四条链路同时成立。
实践中建议始终按 4A -> 4B -> 4C 逐层推进，每层都先通过最小测试，再扩到全套回归。

### A：RSM 调试总结

**调试方法：**
1. 先验证 Submit 到结果返回的单请求闭环，再扩展并发。
2. 重点排查 reader 与 Submit 的匹配关系（索引、唯一标识、term）。
3. 在领导者变更场景重点观察是否及时返回 ErrWrongLeader。

**典型错误与修改过程：**
1. 问题：Start 成功后领导权丢失，Submit 卡住。
2. 修复：加入 leadership 变化检测与超时/错位判定，返回 ErrWrongLeader。
3. 问题：applyCh 消费与等待队列关联错误，导致结果串号。
4. 修复：统一 Op 包装体并以唯一标识回填结果。

### B：KV 无快照调试总结

**调试方法：**
1. 先跑单客户端，再跑多客户端并发与分区。
2. 先保证语义正确，再优化 leader 记忆减少无效 RPC。
3. 对 Put 去重链路做重点验证（客户端版本号 + 服务端去重表）。

**典型错误与修改过程：**
1. 问题：Clerk 每次从头找 leader，速度和稳定性不足。
2. 修复：缓存上次成功 leader，失败再轮询切换。
3. 问题：重试 Put 导致重复执行。
4. 修复：服务端按 clientId + seq 去重，重复请求直接返回历史结果。

### C：KV 快照调试总结

**调试方法：**
1. 先让快照可触发，再验证恢复正确性，最后验证大小与性能。
2. 快照内容必须覆盖“状态 + 去重元数据”，否则恢复后语义会错。
3. 重启场景必须验证 Restore 与后续日志衔接是否连续。

**典型错误与修改过程：**
1. 问题：只保存 KV 数据，恢复后去重表丢失，重复写入复现。
2. 修复：把去重状态一起编码进 Snapshot/Restore。
3. 问题：收到 SnapshotValid 后未正确更新状态机进度，导致回退或乱序。
4. 修复：统一快照消息处理路径，先恢复再继续应用新日志。

### 总体修复策略（复盘）

1. 先保证正确性，再做性能调优。
2. 每次只修改一类问题，配合对应子测试快速回归。
3. 对不稳定用例做多次重复运行，确认不是偶发通过。
4. 任何对 Raft 的联动修改，都要回归 Lab3 全套。
5. 以 4A+4B+4C 与 Lab3 全通过作为最终验收标准。

## 本轮联调补充

1. 在 Lab5 终态修复后，回归检查了 Lab4 依赖路径（RSM 提交匹配、KV 语义、快照恢复）未出现功能回退。
2. `kvraft1` 全套回归通过；线性化超时提示仍为工具检查时限行为，不代表语义失败。
3. 当前 Lab4 代码可稳定支撑上层分片系统。
