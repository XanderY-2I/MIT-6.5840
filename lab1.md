# Lab 1: MapReduce 系统

系统由 **Master（主节点）** 和 **Worker（工作节点）** 组成，两者之间通过 RPC 通信传输任务。
```mermaid
sequenceDiagram

participant Worker
participant Master

Worker->>Master: RPC GetTask()
Master-->>Worker: MapTask

Worker->>Worker: 执行 Map()

Worker->>Master: RPC ReportTaskDone()

Worker->>Master: RPC GetTask()
Master-->>Worker: ReduceTask

Worker->>Worker: 执行 Reduce()

Worker->>Master: RPC ReportTaskDone()

Worker->>Master: RPC GetTask()
Master-->>Worker: ExitTask
```
任务流程：  
任务先通过 **Map** 分割为小任务，传给 **Reduce** 处理，然后合并成最终结果。
```mermaid
flowchart LR

Input[输入数据<br>Input Files]

Map1[Map Worker 1]
Map2[Map Worker 2]
Map3[Map Worker 3]

Shuffle[Shuffle / 分区<br>按 key 分组]

Reduce1[Reduce Worker 1]
Reduce2[Reduce Worker 2]

Output[最终结果<br>Output Files]

Input --> Map1
Input --> Map2
Input --> Map3

Map1 --> Shuffle
Map2 --> Shuffle
Map3 --> Shuffle

Shuffle --> Reduce1
Shuffle --> Reduce2

Reduce1 --> Output
Reduce2 --> Output

```
---

## Task 1: rpc.go 定义 RPC 通讯

**作用：**  
- 规定 Worker 向 Master 请求任务时的数据格式  
- 规定 Master 回复时包含的信息

**代码结构图：**
```mermaid
classDiagram
class TaskType {
  <<const>>
  MapTask
  ReduceTask
  WaitTask
  ExitTask
}
class TaskArgs {
  int TaskType
  int TaskId
}
class TaskReply {
  int TaskType
  int TaskId
  string FileName
  int NReduce
  int MapNum
}
class masterSock {
  +string socketPath()
}
TaskArgs --> TaskType
TaskReply --> TaskType
masterSock --> TaskArgs
masterSock --> TaskReply
```

**通信流程：**
```mermaid
sequenceDiagram

participant Worker
participant RPC
participant Master

Worker->>RPC: TaskArgs
RPC->>Master: 请求任务
Master-->>RPC: TaskReply
RPC-->>Worker: 返回任务信息
Worker->>Worker: 执行 Map/Reduce
Worker->>RPC: TaskArgs(任务完成)
RPC->>Master: 上报完成
```
---

## Task 2: worker.go 计算引擎

**作用：**  
- 轮询获取任务  
- 收到任务后开始执行  
- 数据处理的中间产物均匀分配到不同的临时文件
```mermaid
flowchart LR

Worker[Worker 主循环]

Map[performMap]

Reduce[performReduce]

RPC[call RPC]

Hash[ihash]

Worker --> RPC
Worker --> Map
Worker --> Reduce

Map --> Hash
Reduce --> Hash
```

**主要函数：**  
- `func worker()`  
```mermaid
flowchart TD

Start[Worker 启动]

Request[RPC 请求任务<br>Master.GetTask]

Check{任务类型}

MapTask[执行 Map<br>performMap]

ReduceTask[执行 Reduce<br>performReduce]

WaitTask[等待 1 秒]

ExitTask[退出 Worker]

ReportMap[RPC 汇报 Map 完成<br>Master.TaskDone]

ReportReduce[RPC 汇报 Reduce 完成<br>Master.TaskDone]

Start --> Request

Request --> Check

Check -->|MapTask| MapTask
Check -->|ReduceTask| ReduceTask
Check -->|WaitTask| WaitTask
Check -->|ExitTask| ExitTask

MapTask --> ReportMap
ReduceTask --> ReportReduce

ReportMap --> Request
ReportReduce --> Request

WaitTask --> Request
```
- `func call()`  
```mermaid
sequenceDiagram

participant Worker
participant RPC
participant Master

Worker->>RPC: GetTask(TaskArgs)
RPC->>Master: RPC 调用

Master-->>RPC: TaskReply
RPC-->>Worker: 返回任务

Worker->>Worker: 执行 Map / Reduce

Worker->>RPC: TaskDone(TaskArgs)
RPC->>Master: RPC 调用

Master-->>RPC: 确认完成
RPC-->>Worker: 返回结果
```
- `func performMap()`  
```mermaid
flowchart TD

Start[读取输入文件]

MapFunc["调用 mapf<br>生成 KeyValue"]

Partition["根据 ihash(key)%NReduce<br>分区"]

TempFile[写入临时文件]

Rename["原子重命名<br>mr-X-Y"]

End[Map 完成]

Start --> MapFunc
MapFunc --> Partition
Partition --> TempFile
TempFile --> Rename
Rename --> End
```
- `func performReduce()`
```mermaid
flowchart TD

Start[读取所有中间文件<br>mr-X-Y]

Decode[JSON 解码 KeyValue]

Collect[收集中间数据]

Sort[按 Key 排序]

Group[相同 Key 分组]

ReduceFunc[调用 reducef]

Write[写入输出文件]

Rename[原子重命名<br>mr-out-Y]

End[Reduce 完成]

Start --> Decode
Decode --> Collect
Collect --> Sort
Sort --> Group
Group --> ReduceFunc
ReduceFunc --> Write
Write --> Rename
Rename --> End
```

---

## Task 3: master.go 调度器和元数据中心

**作用：**  
- 记录未处理的文件并分发任务  
- 监控任务状态和进度  
- 使用同步锁防止多个 Worker 抢占同一任务
```mermaid
flowchart TD
%% Master 核心结构
Master["Master Struct"]
GetTask["GetTask()<br>任务分配"]
TaskDone["TaskDone()<br>任务完成汇报"]
waitForTask["waitForTask()<br>超时重置"]
server["server()<br>RPC 服务启动"]
Done["Done()<br>检查完成状态"]

%% 关系
Master --> GetTask
Master --> TaskDone
Master --> waitForTask
Master --> server
Master --> Done
```

**核心函数：**

- `GetTask()`
```mermaid
flowchart TD
Start[Worker 请求任务]
CheckPhase{phase?}
CheckPhase -->|MapPhase| MapLoop[遍历 mapTasks]
CheckPhase -->|ReducePhase| ReduceLoop[遍历 reduceTasks]
CheckPhase -->|AllDone| ExitTask[返回 ExitTask]

MapLoop -->|未开始任务| AssignMap[分配 MapTask]
AssignMap --> StartWaitMap[启动 waitForTask 计时]
AssignMap --> ReturnReplyMap[返回 TaskReply]
MapLoop -->|没有任务| WaitMap[返回 WaitTask]

ReduceLoop -->|未开始任务| AssignReduce[分配 ReduceTask]
AssignReduce --> StartWaitReduce[启动 waitForTask 计时]
AssignReduce --> ReturnReplyReduce[返回 TaskReply]
ReduceLoop -->|没有任务| WaitReduce[返回 WaitTask]
```
- `TaskDone()`
```mermaid
flowchart TD
Start[Worker 汇报任务完成]
CheckType{TaskType?}

CheckType -->|MapTask| UpdateMap["更新 mapTasks 状态为 2"]
CheckType -->|ReduceTask| UpdateReduce["更新 reduceTasks 状态为 2"]

UpdateMap --> CheckPhaseMap{"mapDoneNum == len(files)?"}
CheckPhaseMap -->|Yes| PhaseReduce[phase=1]
CheckPhaseMap -->|No| EndMap[继续等待]

UpdateReduce --> CheckPhaseReduce{"reduceDoneNum == nReduce?"}
CheckPhaseReduce -->|Yes| PhaseAllDone[phase=2]
CheckPhaseReduce -->|No| EndReduce[继续等待]
```
- `waitForTask()`
```mermaid
flowchart TD
Start[启动 waitForTask]
Sleep[等待 10 秒]
CheckStatus{任务状态 == 1?}
Start-->Sleep
Sleep-->CheckStatus
CheckStatus -->|Yes| Reset[重置任务状态为 0]
CheckStatus -->|No| End[任务已完成]
```
- `server()`
```mermaid
flowchart TD
Start[启动 RPC 服务]
Register["rpc.Register(Master)"]
Handle["rpc.HandleHTTP()"]
Listen[Unix Socket 监听]
Serve[启动 HTTP 服务 go http.Serve]
Start --> Register --> Handle --> Listen --> Serve
```

## Task 总结

1. **实现 MapReduce 基本框架**

   * Worker 通过 RPC 向 Master 请求任务
   * Master 负责分配 Map / Reduce 任务
   * Worker 执行 Map 或 Reduce 计算
   * 测试：`go run mrcoordinator.go pg*.txt` + `go run mrworker.go wc.so`

2. **实现 Map 阶段**

   * Worker 读取输入文件
   * 调用 `mapf()` 生成 KeyValue
   * 通过 `ihash(key) % NReduce` 分区
   * 写入中间文件 `mr-X-Y`

3. **实现 Reduce 阶段**

   * Worker 读取所有 `mr-X-Y` 中间文件
   * 按 Key 排序并分组
   * 调用 `reducef()` 计算最终结果
   * 写入输出文件 `mr-out-Y`

4. **实现 Master 调度机制**

   * Master 维护 MapTask 和 ReduceTask 状态
   * Worker 通过 `GetTask()` 获取任务
   * Worker 完成任务后调用 `TaskDone()` 上报

5. **实现任务超时重试机制**

   * Master 为每个任务启动 `waitForTask()` 计时
   * 若 Worker 在 10 秒内未完成任务
   * Master 将任务状态重置并重新分配

6. **实现任务阶段切换**

   * Map 阶段完成后进入 Reduce 阶段
   * Reduce 阶段完成后返回 ExitTask
   * Worker 收到 ExitTask 后退出

## 本轮联调补充

1. 在后续 Lab3/4/5 全仓回归中，Lab1 的构建与测试保持通过，未出现回归问题。
2. Map/Reduce 的核心路径（任务分发、超时重试、Map->Reduce 阶段切换）在当前代码状态下稳定可用。
3. Lab1 相关代码已满足“作为后续实验基础组件”的稳定性要求。