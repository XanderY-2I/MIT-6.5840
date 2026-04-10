package mr

const (
	MapTask    = iota // map任务
	ReduceTask        // reduce任务
	WaitTask          // 等待
	ExitTask          // 退出
)

type TaskArgs struct {
	TaskType int // 任务类型
	TaskId   int // 任务编号
}

type TaskReply struct {
	TaskType int    // 任务类型
	TaskId   int    // 任务编号
	FileName string // 读取原始文件名
	NReduce  int    // 用于分区
	MapNum   int    // 总任务数
}


