package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io/ioutil"
	"log"
	"net/rpc"
	"os"
	"sort"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// 排序辅助结构
type ByKey []KeyValue

func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // 全局存储 socket 路径

// Worker 主循环
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	coordSockName = sockname // 初始化 socket 路径

	for {
		args := TaskArgs{}
		reply := TaskReply{}

		// 1. 请求任务 (RPC) - 注意这里改成了 Coordinator.GetTask
		ok := call("Coordinator.GetTask", &args, &reply)
		if !ok || reply.TaskType == ExitTask {
			break
		}

		switch reply.TaskType {
		case MapTask:
			performMap(mapf, reply)
			// 2. 汇报 Map 完成 (RPC)
			call("Coordinator.TaskDone", &TaskArgs{TaskType: MapTask, TaskId: reply.TaskId}, &TaskReply{})
		case ReduceTask:
			performReduce(reducef, reply)
			// 3. 汇报 Reduce 完成 (RPC)
			call("Coordinator.TaskDone", &TaskArgs{TaskType: ReduceTask, TaskId: reply.TaskId}, &TaskReply{})
		case WaitTask:
			time.Sleep(time.Second)
		}
	}
}

// --- Map 具体实现 ---
func performMap(mapf func(string, string) []KeyValue, reply TaskReply) {
	content, err := ioutil.ReadFile(reply.FileName)
	if err != nil {
		log.Fatalf("cannot read %v", reply.FileName)
	}

	kva := mapf(reply.FileName, string(content))

	// 准备 nReduce 个临时文件和 JSON 编码器
	tempFiles := make([]*os.File, reply.NReduce)
	encoders := make([]*json.Encoder, reply.NReduce)
	for i := 0; i < reply.NReduce; i++ {
		// 使用 ioutil.TempFile 创建临时文件，确保操作的原子性
		f, err := ioutil.TempFile("", "mr-tmp-*")
		if err != nil {
			log.Fatalf("cannot create temp file")
		}
		tempFiles[i] = f
		encoders[i] = json.NewEncoder(f)
	}

	// 将结果哈希分发到对应的临时文件
	for _, kv := range kva {
		bucket := ihash(kv.Key) % reply.NReduce
		encoders[bucket].Encode(&kv)
	}

	// 关闭并原子改名
	for i, f := range tempFiles {
		f.Close()
		oname := fmt.Sprintf("mr-%d-%d", reply.TaskId, i)
		os.Rename(f.Name(), oname)
	}
}

// --- Reduce 具体实现 ---
func performReduce(reducef func(string, []string) string, reply TaskReply) {
	intermediate := []KeyValue{}
	// 读取属于本 Reduce 任务的所有中间文件 (mr-X-TaskId)
	for i := 0; i < reply.MapNum; i++ {
		oname := fmt.Sprintf("mr-%d-%d", i, reply.TaskId)
		file, err := os.Open(oname)
		if err != nil {
			continue // 某些 Map 任务可能还没产生文件（理论上不应发生）
		}
		dec := json.NewDecoder(file)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break
			}
			intermediate = append(intermediate, kv)
		}
		file.Close()
	}

	// 排序
	sort.Sort(ByKey(intermediate))

	oname := fmt.Sprintf("mr-out-%d", reply.TaskId)
	ofile, _ := ioutil.TempFile("", "mr-tmp-*")

	// 聚合相同的 Key 并调用 reducef
	i := 0
	for i < len(intermediate) {
		j := i + 1
		for j < len(intermediate) && intermediate[j].Key == intermediate[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, intermediate[k].Value)
		}
		output := reducef(intermediate[i].Key, values)
		fmt.Fprintf(ofile, "%v %v\n", intermediate[i].Key, output)
		i = j
	}

	ofile.Close()
	// 原子改名为最终输出文件
	os.Rename(ofile.Name(), oname)
}

// RPC 调用辅助函数
func call(rpcname string, args interface{}, reply interface{}) bool {
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		// 拨号失败通常意味着 Coordinator 已经关闭
		return false
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}