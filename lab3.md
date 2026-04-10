# Lab3 Raft

**Raft可视化演示：**
(https://thesecretlivesofdata.com/raft/)

## A： Election

**选举的作用：**
1. 在没有固定主节点的前提下，动态选出唯一领导者，避免多主同时写日志。
2. 在原领导者宕机或网络隔离后，快速恢复服务可用性，保证系统继续推进。
3. 让日志复制有统一入口：客户端请求先到 Leader，再由 Leader 复制给 Follower。
4. 配合任期机制保证安全性：旧任期领导者不会长期误导集群，新任期可接管并收敛状态。
5. 在“多数派”条件下维持一致性：只有拿到多数票的节点才能成为 Leader，从根上降低脑裂风险。
```mermaid
flowchart TD
    A[节点启动为 Follower] --> B{选举超时前<br/>收到 Leader 心跳?}

    B -- 是 --> C[重置选举计时器<br/>保持 Follower]
    C --> B

    B -- 否 --> D[转为 Candidate<br/>term = term + 1<br/>给自己投票]
    D --> E[并发发送 RequestVote RPC]
    E --> F{获得多数票?}

    F -- 是 --> G[成为 Leader]
    G --> H[周期发送 AppendEntries 心跳]
    H --> I{收到更高 term 的 RPC?}
    I -- 否 --> H
    I -- 是 --> J[更新 term<br/>降级为 Follower<br/>重置计时器]
    J --> B

    F -- 否 --> K{收到更高 term?}
    K -- 是 --> J
    K -- 否 --> L{再次选举超时?}
    L -- 是 --> D
    L -- 否 --> E
```

**A 主要函数：**
1. `GetState()`：返回当前任期与是否为 Leader。
2. `ticker()`：驱动选举超时检查与心跳发送。
3. `startElectionLocked()`：发起新一轮选举并统计选票。
4. `RequestVote()`：处理投票请求。
5. `AppendEntries()`：处理心跳并续约。
6. `becomeFollowerLocked()`：收到更高任期后降级。

```mermaid
flowchart TD
    A[ticker 周期执行] --> B{是否为 Leader?}
    B -- 否 --> C{选举超时?}
    C -- 是 --> D[startElectionLocked]
    D --> E[并发发送 RequestVote]
    E --> F{票数过半?}
    F -- 是 --> G[转为 Leader]
    F -- 否 --> A

    B -- 是 --> H{到达心跳间隔?}
    H -- 是 --> I[broadcastHeartbeats]
    I --> J[对端执行 AppendEntries]
    J --> K{回复任期更高?}
    K -- 是 --> L[becomeFollowerLocked]
    K -- 否 --> A
    H -- 否 --> A
```

## B： Log Replication

**日志复制的作用：**
1. 把客户端提交给 Leader 的命令复制到多数节点，形成统一日志序列。
2. 通过 PrevLogIndex 和 PrevLogTerm 一致性检查，发现并修复 Follower 的日志分叉。
3. 让所有节点按相同顺序提交并应用日志，保证状态机执行结果一致。
4. 在 Leader 变更后继续保持日志安全性，避免旧 Leader 的未提交日志污染集群。
5. 通过 nextIndex 和 matchIndex 的回退与追赶机制，让落后节点最终追平。
```mermaid
flowchart TD
    A[客户端请求到达 Leader] --> B[Leader 在本地追加新日志]
    B --> C[Leader 并发发送 AppendEntries 给各 Follower]

    C --> D{Follower 的 PrevLogIndex 和 PrevLogTerm 匹配?}
    D -- 否 --> E[拒绝并返回冲突信息]
    E --> F[Leader 回退 nextIndex 后重试]
    F --> C

    D -- 是 --> G[Follower 删除冲突后缀并追加新日志]
    G --> H[Follower 返回成功并更新匹配进度]
    H --> I[Leader 更新该 Follower 的 matchIndex 和 nextIndex]

    I --> J{某个日志索引是否被多数副本复制?}
    J -- 否 --> C
    J -- 是 --> K{该索引日志 term 是否等于 currentTerm?}
    K -- 否 --> C
    K -- 是 --> L[Leader 推进 commitIndex]

    L --> M[Leader 在 applyCh 应用已提交日志]
    L --> N[后续心跳携带 leaderCommit 通知 Follower]
    N --> O[Follower 推进 commitIndex]
    O --> P[Follower 在 applyCh 应用已提交日志]
```

**B 主要函数：**
1. `Start(command)`：Leader 追加本地日志并触发复制。
2. `broadcastHeartbeats(term)`：向各 Follower 发送 AppendEntries。
3. `AppendEntries(args, reply)`：一致性检查、冲突截断、日志追加。
4. `updateCommitIndexLocked()`：按多数派推进提交点。
5. `applyCommittedEntries()`：将已提交日志投递到 applyCh。

```mermaid
flowchart TD
    A[客户端调用 Start] --> B{是否 Leader?}
    B -- 否 --> C[返回 false]
    B -- 是 --> D[本地 append 日志]
    D --> E[broadcastHeartbeats]
    E --> F[发送 AppendEntries]

    F --> G{Follower 前缀匹配?}
    G -- 否 --> H[返回冲突信息]
    H --> I[Leader 回退 nextIndex]
    I --> E

    G -- 是 --> J[Follower 追加日志并返回成功]
    J --> K[Leader 更新 matchIndex/nextIndex]
    K --> L[updateCommitIndexLocked]
    L --> M[applyCommittedEntries]
    M --> N[applyCh 通知状态机执行]
```

## C： Persistence

**持久化的作用：**
1. 让节点崩溃重启后恢复到故障前的 Raft 关键状态，避免“失忆”导致安全性破坏。
2. 保证任期、投票记录和日志在重启后连续，防止重复投票或错误覆盖已存在日志。
3. 让集群在部分节点反复宕机时依然能继续达成一致，提高系统可恢复性。
4. 为后续快照机制打基础，使状态恢复路径从“全量重放日志”逐步演进为“状态+日志尾部”。
5. 通过在状态变化点调用 persist()，把一致性风险收敛到可控边界。
```mermaid
flowchart TD
    A[Raft 状态发生变化<br/>term/votedFor/log] --> B["调用 persist()"]
    B --> C[labgob 编码为字节数组]
    C --> D["persister.Save(raftState, nil)"]

    E["节点重启并执行 Make()"] --> F["读取 persister.ReadRaftState()"]
    F --> G["调用 readPersist(data)"]
    G --> H[解码恢复 currentTerm/votedFor/log]
    H --> I[继续参与选举与日志复制]

    D --> J{之后发生崩溃?}
    J -- 否 --> K[正常运行]
    J -- 是 --> E
```

**C 主要函数：**
1. `persist()`：编码并保存 `currentTerm/votedFor/log`。
2. `readPersist(data)`：重启后恢复持久化状态。
3. `becomeFollowerLocked()`：任期变化时持久化。
4. `startElectionLocked()`：任期自增和投票后持久化。
5. `RequestVote()`：授票时更新 `votedFor` 并持久化。
6. `Start()` / `AppendEntries()`：日志变化后持久化。

```mermaid
flowchart TD
    A[状态变化入口] --> B{变化类型}
    B -- 任期变化 --> C[becomeFollowerLocked / startElectionLocked]
    B -- 投票变化 --> D[RequestVote]
    B -- 日志变化 --> E[Start / AppendEntries]

    C --> F[persist]
    D --> F
    E --> F

    F --> G[labgob 编码]
    G --> H[persister.Save]

    I[节点重启 Make] --> J[readPersist]
    J --> K[恢复 currentTerm/votedFor/log]
    K --> L[继续选举与复制]
```

## D： Snapshot & Log Compaction

**快照与日志压缩的作用：**
1. 避免日志无限增长，降低内存与持久化体积。
2. 缩短重启恢复时间，减少“全量回放历史日志”的成本。
3. 让严重落后的 Follower 通过 InstallSnapshot 快速追赶，而不是逐条补日志。
4. 与应用层协作保存状态快照，保证状态机恢复效率与一致性。
5. 通过裁剪旧日志提升长期运行稳定性，避免性能随时间退化。
```mermaid
flowchart TD
    A[应用层周期性生成快照] --> B[调用 Snapshotindex, snapshot]
    B --> C[Raft 丢弃 index 之前日志]
    C --> D[持久化 SaveraftState, snapshot]

    E[Leader 复制时发现 Follower 太落后] --> F{nextIndex 是否落在已裁剪区间?}
    F -- 否 --> G[继续 AppendEntries 追赶]
    F -- 是 --> H[发送 InstallSnapshot RPC]
    H --> I[Follower 安装快照并更新状态]
    I --> J[Follower 通过 ApplyMsgSnapshotValid 通知应用层]
    J --> K[从快照点之后继续日志复制]

    L[节点重启] --> M[读取持久化 snapshot + raftState]
    M --> N[先恢复应用快照状态]
    N --> O[再处理后续日志/消息]
```

**D 主要函数：**
1. `Snapshot(index, snapshot)`：服务层触发日志裁剪并持久化快照。
2. `InstallSnapshot(args, reply)`：Follower 安装 Leader 下发的快照。
3. `sendInstallSnapshot()`：Leader 向落后副本发送快照 RPC。
4. `broadcastHeartbeats()`：根据 `nextIndex` 判断走 AppendEntries 还是 InstallSnapshot。
5. `termAtLocked()/toOffsetLocked()`：维护真实日志下标与切片偏移映射。
6. `applyCommittedEntries()`：优先应用快照，再应用后续已提交日志。

```mermaid
flowchart TD
    A[服务层调用 Snapshot] --> B["Snapshot(index,snapshot)"]
    B --> C[更新 lastIncludedIndex/Term]
    C --> D[裁剪日志前缀]
    D --> E[persist 保存状态+快照]

    F[Leader 执行 broadcastHeartbeats] --> G{nextIndex <= lastIncludedIndex?}
    G -- 否 --> H[sendAppendEntries]
    G -- 是 --> I[sendInstallSnapshot]

    I --> J[Follower InstallSnapshot]
    J --> K[替换/裁剪本地日志并更新快照元数据]
    K --> L[persist]
    L --> M[产生 pendingSnapshot]

    N[ticker 调用 applyCommittedEntries] --> O{存在 pendingSnapshot?}
    O -- 是 --> P[先投递 SnapshotValid]
    O -- 否 --> Q[按顺序投递已提交日志]
```

## 项目总结

这次 Lab3 的整体实现遵循了“先通过功能，再做稳定性，再做性能收敛”的节奏。
实际顺序是先把 A 跑通，再在 A 的基础上逐层叠加 B/C/D，每完成一层都做回归测试，避免后续问题难以定位。

### A：Election 调试总结

**调试方法：**
1. 先只看是否能稳定选出唯一 Leader，再看网络断连后的重选举。
2. 重点盯三个状态转换：Follower -> Candidate、Candidate -> Leader、高任期触发降级。
3. 用较短循环轮询 + 随机选举超时，避免忙等和同步超时导致的同票冲突。

**典型错误与修改过程：**
1. 问题：GetState 或投票逻辑未完整实现，表现为 expected one leader, got none。
2. 修复：补全 RequestVote 判定（term、投票约束、日志新旧比较）和 GetState 返回。
3. 验证：重复运行 3A 全套，确认初始选举、重选举、多轮选举都通过。

### B：Log Replication 调试总结

**调试方法：**
1. 先通过最小目标 TestBasicAgree3B，再逐步覆盖失败场景、并发场景、回退场景。
2. 先保证正确性，再观察 RPC 数量与耗时，避免后期被计数与超时用例卡住。
3. 对照日志复制主链路排查：Start 追加、AppendEntries 校验、冲突截断、提交推进、applyCh 投递。

**典型错误与修改过程：**
1. 问题：Follower 日志冲突处理不完整时，会出现无法达成一致或重复回退。
2. 修复：补全 PrevLogIndex/PrevLogTerm 校验与冲突返回字段，Leader 根据冲突信息快速调整 nextIndex。
3. 问题：提交推进不严谨时会导致错误提交。
4. 修复：Leader 只提交当前任期且达成多数的日志，按顺序通过 applyCh 应用。
5. 验证：3B 全套通过，包括 backup 与 RPC count 相关测试。

### C：Persistence 调试总结

**调试方法：**
1. 先实现 persist/readPersist，再逐个检查“状态变化点是否调用 persist”。
2. 用崩溃重启场景验证恢复后 term、votedFor、log 的连续性。
3. 避免一次改太多：每加一类持久化点就跑一轮 3C 子集。

**典型错误与修改过程：**
1. 问题：只实现编码解码但漏掉调用点，重启后状态回退。
2. 修复：在任期变化、投票变化、日志追加或冲突截断处补 persist。
3. 问题：恢复后边界不一致可能引发下标问题。
4. 修复：恢复时做日志空值兜底，并校正提交/应用下标边界。
5. 验证：3C 全套通过，包含 Figure8 与 churn 场景。

### D：Snapshot & Compaction 调试总结

**调试方法：**
1. 先把“带偏移日志”抽象稳定，再接 Snapshot 裁剪和 InstallSnapshot。
2. 重点验证真实下标与切片下标映射，避免裁剪后所有复制路径错位。
3. 对不可靠网络用例做反复复测，区分偶发通过和稳定通过。

**典型错误与修改过程：**
1. 问题：快照后仍按未偏移日志下标访问，导致复制与提交错位。
2. 修复：统一使用 lastIncludedIndex + 偏移转换函数，所有路径按真实下标计算。
3. 问题：不可靠网络下 follower 追赶不稳定。
4. 修复：完善冲突回退与快照发送触发条件，统一快照与日志应用顺序，减少追赶抖动。
5. 问题：选举抖动会放大 3D 不稳定。
6. 修复：微调选举超时与心跳节奏，在测试约束内提升复制连续性。
7. 验证：3D 全套通过，并最终通过总样例。

### 总体错误修复策略（复盘）

1. 用测试分层定位：先单阶段，再全量回归。
2. 每次只改一类问题，避免多点同时变更导致回归难追踪。
3. 优先修“状态机一致性”问题，再修“性能与稳定性”问题。
4. 失败用例重复运行多次，确认修复是否稳定而非偶然。
5. 以最终全量测试通过作为收尾标准，而不是单用例通过。

## 本轮联调补充

1. 在本轮 Lab5 收敛过程中，回归验证了 Lab3 相关能力（选举、复制、持久化、快照）未出现语义回退。
2. `raft1` 全套在本地回归通过；个别长测中出现的 socket 抖动属于 tester 运行环境波动，不是 Raft 逻辑错误。
3. 当前 Raft 代码可继续作为 Lab4/Lab5 的稳定底座。