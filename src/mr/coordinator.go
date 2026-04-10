package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

type Coordinator struct {
	// Your definitions here.
	files         []string // 输入文件名列表
	nReduce       int      // reduce任务数量
	mapTasks      []int    // 0:未开始 1：运行中 2：已完成
	reduceTasks   []int
	phase         int        // 0：map 1:reduce 2:alldone
	mu            sync.Mutex // 锁
	mapDoneNum    int
	reduceDoneNum int
}

// Your code here -- RPC handlers for the worker to call.

// GetTask 分配任务给 Worker
func (c *Coordinator) GetTask(args *TaskArgs, reply *TaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.phase == 0 {
		for i, status := range c.mapTasks {
			if status == 0 {
				reply.TaskType = MapTask
				reply.FileName = c.files[i]
				reply.TaskId = i
				reply.NReduce = c.nReduce
				c.mapTasks[i] = 1
				go c.waitForTask(0, i)
				return nil
			}
		}
		reply.TaskType = WaitTask
	} else if c.phase == 1 {
		for i, status := range c.reduceTasks {
			if status == 0 {
				reply.TaskType = ReduceTask
				reply.TaskId = i
				reply.MapNum = len(c.files)
				c.reduceTasks[i] = 1
				go c.waitForTask(1, i)
				return nil
			}
		}
		reply.TaskType = WaitTask
	} else {
		reply.TaskType = ExitTask
	}
	return nil
}

// TaskDone 任务完成的回调
func (c *Coordinator) TaskDone(args *TaskArgs, reply *TaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if args.TaskType == MapTask {
		if c.mapTasks[args.TaskId] != 2 {
			c.mapTasks[args.TaskId] = 2
			c.mapDoneNum++
		}
	} else if args.TaskType == ReduceTask {
		if c.reduceTasks[args.TaskId] != 2 {
			c.reduceTasks[args.TaskId] = 2
			c.reduceDoneNum++
		}
	}

	// 检查阶段转换
	if c.phase == 0 && c.mapDoneNum == len(c.files) {
		c.phase = 1
	} else if c.phase == 1 && c.reduceDoneNum == c.nReduce {
		c.phase = 2
	}
	return nil
}

// 监控任务超时，如果10秒没完成则重置为未开始
func (c *Coordinator) waitForTask(taskType int, taskId int) {
	time.Sleep(10 * time.Second)
	c.mu.Lock()
	defer c.mu.Unlock()

	if taskType == 0 { // Map
		if c.mapTasks[taskId] == 1 {
			c.mapTasks[taskId] = 0
		}
	} else { // Reduce
		if c.reduceTasks[taskId] == 1 {
			c.reduceTasks[taskId] = 0
		}
	}
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.phase == 2
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int, sockname string) *Coordinator {
	c := Coordinator{
		files:       files,
		nReduce:     nReduce,
		mapTasks:    make([]int, len(files)),
		reduceTasks: make([]int, nReduce),
		phase:       0,
	}

	// sockname is defined and passed from mrcoordinator.go.
	c.server(sockname)
	return &c
}
