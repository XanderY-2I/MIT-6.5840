# Lab 2: Key/Value Server

系统由 **Clerk（客户端）** 和 **KV Server（服务器端）** 组成，客户端通过 RPC 向服务器发起请求，服务器维护内存中的 key/value 数据结构和版本号。

```mermaid
flowchart LR

Client[Clerk 客户端] --> RPC[RPC 调用]

RPC --> Get[KVServer.Get]
RPC --> Put[KVServer.Put]

Get --> Lock[加锁 Mutex]
Put --> Lock

Lock --> Map[(data map)]

Map --> Value[value]
Map --> Version[version]

Value --> Reply[返回结果]
Version --> Reply
```

任务流程：

1. 客户端调用 `Clerk.Put` 或 `Clerk.Get`
2. 服务器根据请求类型检查版本号并更新 key/value
3. 对于 `Put` 操作，服务器条件执行（基于版本号）
4. 对于丢失 RPC，客户端可重试请求
5. 客户端使用 key/value 实现锁时，通过 Put/Get 条件操作保证互斥

```mermaid
flowchart LR
ClientNode[客户端 Clerk] --> RPCNode[RPC 调用]
RPCNode --> ServerNode[KV Server]
ServerNode --> RPCNode
RPCNode --> ClientNode
LockNode[锁操作 Acquire/Release] --> ClientNode
ClientNode --> LockNode
```

**KV lock:**
```mermaid
flowchart LR
Client[客户端 Lock]
Client --> Clerk[Clerk RPC]
Clerk --> RPC[RPC 调用]
RPC --> Server[KVServer]
Server --> KVStore[(KV Map)]
KVStore --> Server
Server --> RPC
RPC --> Clerk
Clerk --> Client
```

---

## Task 1: kvsrv1/client.go 客户端实现

**作用：**

* 实现 Clerk 的 `Put` 和 `Get` 方法
* 向服务器发送 RPC 请求
* 在不可靠网络下重试 RPC
* 正确处理 `rpc.ErrVersion` / `rpc.ErrMaybe` / `rpc.ErrNoKey`

**整体流程：**

```mermaid
flowchart TD

Start[客户端启动] --> MakeClerk[MakeClerk 创建 Clerk]

MakeClerk --> ClerkObj[生成 Clerk 对象<br>clnt + server]

ClerkObj --> WaitCall[等待用户调用]

WaitCall --> GetCall[调用 Get]
WaitCall --> PutCall[调用 Put]

GetCall --> GetFunc[执行 Get RPC 逻辑]
PutCall --> PutFunc[执行 Put RPC 逻辑]

GetFunc --> ReturnGet[返回 value version err]
PutFunc --> ReturnPut[返回 err]

ReturnGet --> WaitCall
ReturnPut --> WaitCall
```

**主要函数：**
- Get()
```mermaid
flowchart TD
Start[调用 Get] --> LoopStart[进入无限循环]
LoopStart --> BuildArgs[构造 GetArgs]
BuildArgs --> SendRPC[发送 RPC: KVServer.Get]
SendRPC --> RPCResult{RPC 是否成功}
RPCResult -- 是 --> ReturnResult[返回 value version err]
RPCResult -- 否 --> Sleep[等待100ms]
Sleep --> LoopStart
```

- Put()
```mermaid
flowchart TD
Start[调用 Put] --> Init[firstAttempt = true]
Init --> LoopStart[进入循环]
LoopStart --> BuildArgs[构造 PutArgs]
BuildArgs --> SendRPC[发送 RPC: KVServer.Put]
SendRPC --> RPCResult{RPC 是否成功}
RPCResult -- 否 --> Retry[标记 firstAttempt = false]
Retry --> Sleep[等待100ms]
Sleep --> LoopStart
RPCResult -- 是 --> CheckVersion{是否重试过<br>且 ErrVersion}
CheckVersion -- 是 --> Maybe[返回 ErrMaybe]
CheckVersion -- 否 --> ReturnErr[返回 reply.Err]
```
---

## Task 2: kvsrv1/server.go 服务器实现

**作用：**

* 维护内存 map: `key -> (value, version)`
* 处理客户端 `Put` / `Get` 请求
* 条件更新 key/value（保证版本号匹配）
* 支持 `rpc.ErrVersion` / `rpc.ErrNoKey`

**整体流程图：**

```mermaid
flowchart TD

Start[系统启动] --> MakeKVServer[MakeKVServer 初始化服务器]

MakeKVServer --> InitMap[创建 data map 存储 KV 数据]
InitMap --> WaitRPC[等待客户端 RPC 请求]

WaitRPC --> RPCGet[收到 RPC: KVServer.Get]
WaitRPC --> RPCPut[收到 RPC: KVServer.Put]

RPCGet --> GetFunc[执行 Get 函数]
RPCPut --> PutFunc[执行 Put 函数]

GetFunc --> ReturnGet[返回 Value + Version + Err]
PutFunc --> ReturnPut[返回 Err]

ReturnGet --> WaitRPC
ReturnPut --> WaitRPC
```

**重要函数：**
- Get()
```mermaid
flowchart TD

Start[Get RPC 请求到达] --> Lock[加锁 kv.mu.Lock]

Lock --> Search[在 data map 查找 key]

Search --> Exist{key 是否存在}

Exist -- 否 --> NoKey[reply.Err = ErrNoKey]
NoKey --> Unlock1[释放锁]
Unlock1 --> End1[返回结果]

Exist -- 是 --> ReadValue[读取 value 和 version]

ReadValue --> SetReply[reply.Value = value<br>reply.Version = version<br>reply.Err = OK]

SetReply --> Unlock2[释放锁]
Unlock2 --> End2[返回结果]
```
- Put()
```mermaid
flowchart TD

Start[Put RPC 请求到达] --> Lock[加锁 kv.mu.Lock]

Lock --> Search[在 data map 查找 key]

Search --> Exist{key 是否存在}

Exist -- 否 --> VersionCheck{args.Version == 0 ?}

VersionCheck -- 是 --> CreateKey[创建新 key<br>value=args.Value<br>version=1]
CreateKey --> OK1[reply.Err = OK]
OK1 --> Unlock1[释放锁]
Unlock1 --> End1[返回结果]

VersionCheck -- 否 --> NoKey[reply.Err = ErrNoKey]
NoKey --> Unlock2[释放锁]
Unlock2 --> End2[返回结果]

Exist -- 是 --> VersionMatch{version 是否匹配}

VersionMatch -- 是 --> Update[更新 value<br>version+1]
Update --> OK2[reply.Err = OK]
OK2 --> Unlock3[释放锁]
Unlock3 --> End3[返回结果]

VersionMatch -- 否 --> ErrVersion[reply.Err = ErrVersion]
ErrVersion --> Unlock4[释放锁]
Unlock4 --> End4[返回结果]
```
**client-server完整通信图：**
```mermaid
flowchart LR

Client[Clerk 客户端]

Client --> GetCall[Get]
Client --> PutCall[Put]

GetCall --> RPC1[RPC KVServer.Get]
PutCall --> RPC2[RPC KVServer.Put]

RPC1 --> Server[KVServer]
RPC2 --> Server

Server --> Data[(KV map)]

Data --> Server

Server --> Reply[返回结果]

Reply --> Client
```
---

## Task 3: 使用 KV Server 实现锁 kvsrv1/lock/lock.go

**作用：**

* 每个锁有唯一名字
* 提供 `Acquire` 和 `Release` 方法
* 通过 KV Server 存储锁状态，保证互斥
* 支持多客户端、可靠网络或不可靠网络

**锁的整体流程：**

```mermaid
flowchart TD

Start[创建锁对象] --> MakeLock[MakeLock]

MakeLock --> GenID[生成随机客户端ID<br>RandValue]

GenID --> LockObj[Lock对象<br>ck name id]

LockObj --> WaitOp[等待操作]

WaitOp --> AcquireCall[调用 Acquire]
WaitOp --> ReleaseCall[调用 Release]

AcquireCall --> AcquireLogic[尝试获取锁]
ReleaseCall --> ReleaseLogic[尝试释放锁]

AcquireLogic --> WaitOp
ReleaseLogic --> WaitOp
```

**主要函数：**
- Acquire()
```mermaid
flowchart TD
Start[调用 Acquire] --> LoopStart[进入循环]
LoopStart --> GetLock[调用 Get lockName]
GetLock --> CheckErr{返回错误类型}
CheckErr -->|ErrNoKey| CreateLock[尝试 Put 创建锁 version=0]
CreateLock --> CreateOK{Put成功?}
CreateOK -->|是| Success[获得锁]
CreateOK -->|否| Sleep
CheckErr -->|OK| CheckVal{锁值}
CheckVal -->|空字符串| TryAcquire[Put lockName id version]
TryAcquire --> AcquireOK{Put成功?}
AcquireOK -->|是| Success
AcquireOK -->|否| Sleep
CheckVal -->|等于自己id| Reenter[已经持有锁]
Reenter --> Success
CheckVal -->|被别人占用| Sleep
CheckErr -->|其他错误| Sleep
Sleep --> Wait[等待50ms]
Wait --> LoopStart
```

- Release()
```mermaid
flowchart TD

Start[调用 Acquire] --> LoopStart[进入循环]
LoopStart --> GetLock[调用 GetlockName]
GetLock --> CheckErr{返回错误类型}
CheckErr -->|ErrNoKey| CreateLock[尝试 Put 创建锁<br>version=0]
CreateLock --> CreateOK{Put成功?}
CreateOK -->|是| Success[获得锁]
CreateOK -->|否| Sleep
CheckErr -->|OK| CheckVal{锁值}
CheckVal -->|空字符串| TryAcquire[PutlockName,id,version]
TryAcquire --> AcquireOK{Put成功?}
AcquireOK -->|是| Success
AcquireOK -->|否| Sleep
CheckVal -->|等于自己id| Reenter[已经持有锁]
Reenter --> Success
CheckVal -->|被别人占用| Sleep
CheckErr -->|其他错误| Sleep
Sleep --> Wait[等待50ms]
Wait --> LoopStart
```
---

## Task 4: 不可靠网络处理

**作用：**
**1. 容忍不确定性网络**  
- **活跃性**：Clerk 阻塞重试，确保操作最终完成。  
- **防惊群**：重试间隔 100ms，避免过度消耗资源。

**2. 保证幂等性**  
- 避免重复执行同一操作。  
- **ErrVersion**：  
  - 初次 RPC：版本过期，数据已修改。  
  - 重试 RPC：无法确定前次是否成功。

**3. 精准状态反馈**  
- **rpc.ErrMaybe**：  
  - 消除假失败，避免逻辑误判。  
  - 提示“可能成功”，可通过 `Get` 确认。

**3. 提供准确的状态反馈**

- **引入 `rpc.ErrMaybe` 错误类型**，核心作用是将“不确定性”向上层透传：
  - **消除假失败**：防止 Clerk 简单地将重试中的版本冲突判定为失败，从而避免上层应用逻辑（如分布式锁）出现误判。  
  - **引导后续校验**：告知上层调用者该操作“可能已成功”，此时调用者应通过 `Get` 操作来确认服务器的真实状态，从而决定下一步动作。

**客户端重试流程：**

```mermaid
flowchart TD
    Start[Clerk 调用 Put/Get] --> Init[初始化 firstAttempt = true]
    Init --> Send[发送 RPC 请求]
    Send --> Check{是否收到回复?}
    Check -- 否 (超时) --> MarkRetry[firstAttempt = false]
    MarkRetry --> Sleep[等待 100ms]
    Sleep --> Send
    Check -- 是 --> Handle{处理返回值}
    Handle -- Get 成功 --> ReturnValue[返回 Value / ErrNoKey]
    Handle -- Put OK --> Success[返回成功]
    Handle -- Put ErrVersion --> IsFirst{firstAttempt == true?}
    IsFirst -- 是 --> ErrVer[返回 rpc.ErrVersion]
    IsFirst -- 否 --> ErrMaybe[返回 rpc.ErrMaybe]
    style ErrMaybe fill:#fff4dd,stroke:#d4a017,stroke-width:2px
    style ErrVer fill:#f9f,stroke:#333,stroke-width:2px
```

---

## Task 总结

1. **实现可靠网络下的 KV Server**

   * Clerk: Put/Get 调用 RPC
   * Server: 条件更新 key/value
   * 测试：`make RUN="-run Reliable" kvsrv1`

2. **使用 KV Server 实现锁**

   * Lock 的 Acquire/Release
   * 存储锁状态到 KV Server
   * 测试：`make RUN="-run Reliable" lock1`

3. **处理不可靠网络**

   * Clerk 重试 RPC，处理丢包 / 重排序
   * 处理 Put 的 `ErrMaybe` / `ErrVersion`
   * 测试：`make kvsrv1`

4. **锁在不可靠网络下工作**

   * 修改锁实现，保证 Acquire/Release 正确
   * 测试：`make lock1`

## 本轮联调补充

1. 在后续 Lab4/5 联调与全仓回归中，Lab2 的 KV 与锁语义未出现回归。
2. `ErrVersion`/`ErrMaybe` 的客户端语义与服务端版本控制在不可靠网络场景下保持一致。
3. Lab2 的实现当前可稳定支撑上层 Raft KV 与分片系统测试。

