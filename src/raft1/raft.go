package raft

import (
	"bytes"
	"math/rand"
	"sync"
	"time"

	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

const (
	stateFollower = iota
	stateCandidate
	stateLeader
)

func init() {
	rand.Seed(time.Now().UnixNano())
}

// 一致性节点对象，表示一个参与共识的副本。
type Raft struct {
	mu        sync.Mutex          // 互斥锁，保护下面所有共享状态
	peers     []*labrpc.ClientEnd // 集群中所有节点的远程调用端点
	persister *tester.Persister   // 持久化存储接口（保存一致性状态和快照）
	me        int                 // 当前节点在 peers 中的下标

	// === 一致性论文图二中的核心状态 ===
	currentTerm int
	votedFor    int
	state       int

	lastElectionReset time.Time
	electionTimeout   time.Duration
	lastHeartbeat     time.Time
	heartbeatInterval time.Duration

	log         []LogEntry
	commitIndex int
	lastApplied int

	nextIndex  []int
	matchIndex []int

	// 快照相关元数据：表示日志切片首元素对应的真实日志位置。
	lastIncludedIndex int
	lastIncludedTerm  int
	snapshot          []byte
	pendingSnapshot   *raftapi.ApplyMsg // 待投递给上层状态机的快照消息

	applyCh chan raftapi.ApplyMsg // 向上层服务投递已提交日志或快照
}

// 单条日志项。从第二阶段开始承载状态机命令。
type LogEntry struct {
	Term    int
	Command interface{}
}

// 返回当前任期，以及当前节点是否认为自己是领导者。
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	return rf.currentTerm, rf.state == stateLeader
}

// 将需要持久化的一致性状态编码并写入持久化器。
// 第三阶段持久化部分开始，需要在任期、投票、日志或快照变化时调用。
func (rf *Raft) persist() {
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	if e.Encode(rf.currentTerm) != nil ||
		e.Encode(rf.votedFor) != nil ||
		e.Encode(rf.lastIncludedIndex) != nil ||
		e.Encode(rf.lastIncludedTerm) != nil ||
		e.Encode(rf.log) != nil {
		return
	}
	rf.persister.Save(w.Bytes(), rf.snapshot)
}

// 从持久化字节流中恢复一致性状态。
// 注意：该函数只恢复元数据和日志；快照内容在构造阶段单独读取。
func (rf *Raft) readPersist(data []byte) {
	if len(data) < 1 { // 初次启动，没有历史状态
		return
	}
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)

	var currentTerm int
	var votedFor int
	var lastIncludedIndex int
	var lastIncludedTerm int
	var logs []LogEntry
	if d.Decode(&currentTerm) != nil ||
		d.Decode(&votedFor) != nil ||
		d.Decode(&lastIncludedIndex) != nil ||
		d.Decode(&lastIncludedTerm) != nil ||
		d.Decode(&logs) != nil {
		return
	}

	rf.currentTerm = currentTerm
	rf.votedFor = votedFor
	rf.lastIncludedIndex = lastIncludedIndex
	rf.lastIncludedTerm = lastIncludedTerm
	if len(logs) > 0 {
		rf.log = logs
	} else {
		rf.log = []LogEntry{{Term: rf.lastIncludedTerm}}
	}
	if rf.log[0].Term != rf.lastIncludedTerm {
		rf.log[0].Term = rf.lastIncludedTerm
		rf.log[0].Command = nil
	}
	rf.commitIndex = rf.lastIncludedIndex
	rf.lastApplied = rf.lastIncludedIndex
}

// 返回当前持久化状态大小（测试用于限制日志膨胀）。
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}

// 由上层服务调用，表示指定下标及之前的日志已被包含进快照。
// 一致性模块会裁剪对应日志前缀，并持久化最新状态与快照。
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if index <= rf.lastIncludedIndex || index > rf.lastLogIndexLocked() {
		return
	}

	term := rf.termAtLocked(index)
	offset := rf.toOffsetLocked(index)
	newLog := make([]LogEntry, 1, len(rf.log)-offset)
	newLog[0] = LogEntry{Term: term}
	if offset+1 < len(rf.log) {
		newLog = append(newLog, rf.log[offset+1:]...)
	}
	rf.log = newLog
	rf.lastIncludedIndex = index
	rf.lastIncludedTerm = term
	rf.snapshot = append([]byte(nil), snapshot...)
	if rf.commitIndex < index {
		rf.commitIndex = index
	}
	if rf.lastApplied < index {
		rf.lastApplied = index
	}
	rf.persist()
}

// 请求投票参数：候选节点请求选票时携带的信息。
// 字段必须导出（首字母大写），否则远程调用层不会序列化。
type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// 请求投票返回结果。
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// 处理候选节点拉票请求。
// 核心逻辑：任期比较 + 日志新旧比较 + 一任期最多投一票。
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}

	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	}

	myLastLogIndex, myLastLogTerm := rf.lastLogInfoLocked()
	upToDate := args.LastLogTerm > myLastLogTerm ||
		(args.LastLogTerm == myLastLogTerm && args.LastLogIndex >= myLastLogIndex)

	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && upToDate {
		rf.votedFor = args.CandidateId
		rf.persist()
		rf.resetElectionTimerLocked()
		reply.VoteGranted = true
	} else {
		reply.VoteGranted = false
	}

	reply.Term = rf.currentTerm
}

// 向指定节点发送请求投票远程调用。
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

// 追加日志参数：既用于心跳，也用于日志复制。
type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

// 追加日志返回：包含复制结果及冲突回退提示。
type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictTerm  int
	ConflictIndex int
	ConflictLen   int
}

// 处理领导者发来的心跳与日志复制请求。
// 逻辑包括：任期处理、前缀一致性检查、冲突截断、日志追加、提交推进。
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}

	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	} else if rf.state != stateFollower {
		rf.state = stateFollower
	}

	rf.resetElectionTimerLocked()

	if args.PrevLogIndex < rf.lastIncludedIndex {
		reply.Term = rf.currentTerm
		reply.Success = false
		reply.ConflictTerm = -1
		reply.ConflictIndex = -1
		reply.ConflictLen = rf.lastIncludedIndex + 1
		return
	}

	if args.PrevLogIndex > rf.lastLogIndexLocked() {
		reply.Term = rf.currentTerm
		reply.Success = false
		reply.ConflictTerm = -1
		reply.ConflictIndex = -1
		reply.ConflictLen = rf.lastLogIndexLocked() + 1
		return
	}

	if rf.termAtLocked(args.PrevLogIndex) != args.PrevLogTerm {
		conflictTerm := rf.termAtLocked(args.PrevLogIndex)
		first := args.PrevLogIndex
		for first > rf.lastIncludedIndex && rf.termAtLocked(first-1) == conflictTerm {
			first--
		}
		reply.Term = rf.currentTerm
		reply.Success = false
		reply.ConflictTerm = conflictTerm
		reply.ConflictIndex = first
		reply.ConflictLen = len(rf.log)
		return
	}

	insertAt := args.PrevLogIndex + 1
	changed := false
	for i, e := range args.Entries {
		pos := insertAt + i
		if pos <= rf.lastLogIndexLocked() {
			off := rf.toOffsetLocked(pos)
			if rf.log[off].Term != e.Term {
				rf.log = append(rf.log[:off], args.Entries[i:]...)
				changed = true
				break
			}
			continue
		}
		rf.log = append(rf.log, args.Entries[i:]...)
		changed = len(args.Entries[i:]) > 0
		break
	}
	if changed {
		rf.persist()
	}

	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = min(args.LeaderCommit, rf.lastLogIndexLocked())
	}

	reply.Term = rf.currentTerm
	reply.Success = true
}

// 向指定节点发送追加日志远程调用。
func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}

// 安装快照参数：领导者发送快照时携带的信息。
type InstallSnapshotArgs struct {
	Term              int
	LeaderId          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

// 安装快照返回结果。
type InstallSnapshotReply struct {
	Term int
}

// 处理来自领导者的快照安装请求。
// 当日志缺口已经落在快照之前时，跟随者通过该过程快速追平状态。
func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		rf.mu.Unlock()
		return
	}

	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	} else if rf.state != stateFollower {
		rf.state = stateFollower
	}
	rf.resetElectionTimerLocked()

	if args.LastIncludedIndex <= rf.lastIncludedIndex {
		reply.Term = rf.currentTerm
		rf.mu.Unlock()
		return
	}

	if args.LastIncludedIndex <= rf.lastLogIndexLocked() && rf.termAtLocked(args.LastIncludedIndex) == args.LastIncludedTerm {
		off := rf.toOffsetLocked(args.LastIncludedIndex)
		tail := append([]LogEntry(nil), rf.log[off+1:]...)
		rf.log = append([]LogEntry{{Term: args.LastIncludedTerm}}, tail...)
	} else {
		rf.log = []LogEntry{{Term: args.LastIncludedTerm}}
	}

	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm
	rf.snapshot = append([]byte(nil), args.Data...)
	if rf.commitIndex < rf.lastIncludedIndex {
		rf.commitIndex = rf.lastIncludedIndex
	}
	if rf.lastApplied < rf.lastIncludedIndex {
		rf.lastApplied = rf.lastIncludedIndex
	}
	rf.persist()

	rf.pendingSnapshot = &raftapi.ApplyMsg{
		SnapshotValid: true,
		Snapshot:      append([]byte(nil), args.Data...),
		SnapshotTerm:  args.LastIncludedTerm,
		SnapshotIndex: args.LastIncludedIndex,
	}
	reply.Term = rf.currentTerm
	rf.mu.Unlock()
}

// 向指定节点发送安装快照远程调用。
func (rf *Raft) sendInstallSnapshot(server int, args *InstallSnapshotArgs, reply *InstallSnapshotReply) bool {
	ok := rf.peers[server].Call("Raft.InstallSnapshot", args, reply)
	return ok
}

// 由上层服务调用，尝试在领导者上发起一条新命令。
// 若当前不是领导者，立即返回失败。
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := true

	rf.mu.Lock()
	defer rf.mu.Unlock()

	term = rf.currentTerm
	isLeader = rf.state == stateLeader
	if !isLeader {
		return -1, term, false
	}

	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Command: command})
	rf.persist()
	index = rf.lastLogIndexLocked()
	rf.matchIndex[rf.me] = index
	rf.nextIndex[rf.me] = index + 1
	rf.lastHeartbeat = time.Time{}

	return index, term, isLeader
}

// ticker 是后台循环：
// 1) 领导者按心跳间隔复制日志或发送心跳。
// 2) 跟随者或候选者在超时后发起新一轮选举。
// 3) 尝试把已提交条目投递到 applyCh。
func (rf *Raft) ticker() {
	for true {
		rf.mu.Lock()
		if rf.state == stateLeader {
			if time.Since(rf.lastHeartbeat) >= rf.heartbeatInterval {
				term := rf.currentTerm
				rf.lastHeartbeat = time.Now()
				rf.mu.Unlock()
				rf.broadcastHeartbeats(term)
			} else {
				rf.mu.Unlock()
			}
		} else {
			if time.Since(rf.lastElectionReset) >= rf.electionTimeout {
				rf.startElectionLocked()
			}
			rf.mu.Unlock()
		}

		rf.applyCommittedEntries()

		time.Sleep(10 * time.Millisecond)
	}
}

// randomElectionTimeout 返回随机选举超时，减少同时超时导致的投票冲突。
func (rf *Raft) randomElectionTimeout() time.Duration {
	return time.Duration(650+rand.Intn(300)) * time.Millisecond
}

// resetElectionTimerLocked 在持锁状态下重置选举计时器。
func (rf *Raft) resetElectionTimerLocked() {
	rf.lastElectionReset = time.Now()
	rf.electionTimeout = rf.randomElectionTimeout()
}

// 在持锁状态下切换为跟随者并更新任期。
func (rf *Raft) becomeFollowerLocked(term int) {
	rf.state = stateFollower
	rf.currentTerm = term
	rf.votedFor = -1
	rf.persist()
	rf.resetElectionTimerLocked()
}

// 返回最后一条日志的真实下标与任期。
func (rf *Raft) lastLogInfoLocked() (int, int) {
	idx := rf.lastLogIndexLocked()
	return idx, rf.termAtLocked(idx)
}

// 在持锁状态下发起选举：自增任期、自投一票、并发请求其他节点投票。
func (rf *Raft) startElectionLocked() {
	rf.state = stateCandidate
	rf.currentTerm++
	termStarted := rf.currentTerm
	rf.votedFor = rf.me
	rf.persist()
	rf.resetElectionTimerLocked()

	votes := 1
	lastLogIndex, lastLogTerm := rf.lastLogInfoLocked()
	args := RequestVoteArgs{
		Term:         termStarted,
		CandidateId:  rf.me,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
	}

	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}

		go func(server int, request RequestVoteArgs) {
			reply := RequestVoteReply{}
			if !rf.sendRequestVote(server, &request, &reply) {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			if reply.Term > rf.currentTerm {
				rf.becomeFollowerLocked(reply.Term)
				return
			}

			if rf.state != stateCandidate || rf.currentTerm != termStarted {
				return
			}

			if !reply.VoteGranted {
				return
			}

			votes++
			if votes > len(rf.peers)/2 {
				rf.state = stateLeader
				rf.nextIndex = make([]int, len(rf.peers))
				rf.matchIndex = make([]int, len(rf.peers))
				for i := range rf.peers {
					rf.nextIndex[i] = rf.lastLogIndexLocked() + 1
					rf.matchIndex[i] = rf.lastIncludedIndex
				}
				rf.matchIndex[rf.me] = rf.lastLogIndexLocked()
				rf.nextIndex[rf.me] = rf.lastLogIndexLocked() + 1
				rf.lastHeartbeat = time.Time{}
			}
		}(peer, args)
	}
}

// 由领导者并发向各节点同步状态：
// 优先发送快照安装（若对端太落后），否则发送日志追加。
func (rf *Raft) broadcastHeartbeats(term int) {
	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}

		go func(server int, currentTerm int) {
			rf.mu.Lock()
			if rf.state != stateLeader || rf.currentTerm != currentTerm {
				rf.mu.Unlock()
				return
			}
			next := rf.nextIndex[server]
			if next <= rf.lastIncludedIndex {
				snapArgs := InstallSnapshotArgs{
					Term:              currentTerm,
					LeaderId:          rf.me,
					LastIncludedIndex: rf.lastIncludedIndex,
					LastIncludedTerm:  rf.lastIncludedTerm,
					Data:              append([]byte(nil), rf.snapshot...),
				}
				rf.mu.Unlock()

				reply := InstallSnapshotReply{}
				if !rf.sendInstallSnapshot(server, &snapArgs, &reply) {
					return
				}

				rf.mu.Lock()
				defer rf.mu.Unlock()
				if rf.state != stateLeader || rf.currentTerm != currentTerm {
					return
				}
				if reply.Term > rf.currentTerm {
					rf.becomeFollowerLocked(reply.Term)
					return
				}
				rf.matchIndex[server] = max(rf.matchIndex[server], snapArgs.LastIncludedIndex)
				rf.nextIndex[server] = rf.matchIndex[server] + 1
				return
			}
			prevIdx := next - 1
			startOff := rf.toOffsetLocked(next)
			entries := make([]LogEntry, len(rf.log[startOff:]))
			copy(entries, rf.log[startOff:])
			args := AppendEntriesArgs{
				Term:         currentTerm,
				LeaderId:     rf.me,
				PrevLogIndex: prevIdx,
				PrevLogTerm:  rf.termAtLocked(prevIdx),
				Entries:      entries,
				LeaderCommit: rf.commitIndex,
			}
			rf.mu.Unlock()

			reply := AppendEntriesReply{}
			if !rf.sendAppendEntries(server, &args, &reply) {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			if rf.state != stateLeader || rf.currentTerm != currentTerm {
				return
			}

			if reply.Term > rf.currentTerm {
				rf.becomeFollowerLocked(reply.Term)
				return
			}

			if reply.Success {
				rf.matchIndex[server] = args.PrevLogIndex + len(args.Entries)
				rf.nextIndex[server] = rf.matchIndex[server] + 1
				rf.updateCommitIndexLocked()
				return
			}

			if reply.ConflictTerm == -1 {
				rf.nextIndex[server] = reply.ConflictLen
			} else {
				last := -1
				for i := rf.lastLogIndexLocked(); i > rf.lastIncludedIndex; i-- {
					if rf.termAtLocked(i) == reply.ConflictTerm {
						last = i
						break
					}
				}
				if last >= 0 {
					rf.nextIndex[server] = last + 1
				} else {
					rf.nextIndex[server] = reply.ConflictIndex
				}
			}

			if rf.nextIndex[server] < 1 {
				rf.nextIndex[server] = 1
			}
		}(peer, term)
	}
}

// 按多数派规则推进提交下标。
// 仅提交当前任期的日志，满足一致性安全性要求。
func (rf *Raft) updateCommitIndexLocked() {
	for n := rf.lastLogIndexLocked(); n > rf.commitIndex; n-- {
		if rf.termAtLocked(n) != rf.currentTerm {
			continue
		}
		cnt := 1
		for i := range rf.peers {
			if i == rf.me {
				continue
			}
			if rf.matchIndex[i] >= n {
				cnt++
			}
		}
		if cnt > len(rf.peers)/2 {
			rf.commitIndex = n
			return
		}
	}
}

// 将已提交但未应用的日志顺序发送到应用通道。
// 若存在待处理快照，优先投递快照，避免状态机回退。
func (rf *Raft) applyCommittedEntries() {
	rf.mu.Lock()
	if rf.pendingSnapshot != nil {
		msg := *rf.pendingSnapshot
		rf.pendingSnapshot = nil
		rf.mu.Unlock()
		rf.applyCh <- msg
		return
	}

	start := max(rf.lastApplied+1, rf.lastIncludedIndex+1)
	end := rf.commitIndex
	if start > end {
		rf.mu.Unlock()
		return
	}
	msgs := make([]raftapi.ApplyMsg, 0, end-start+1)
	for i := start; i <= end; i++ {
		msgs = append(msgs, raftapi.ApplyMsg{
			CommandValid: true,
			Command:      rf.log[rf.toOffsetLocked(i)].Command,
			CommandIndex: i,
		})
	}
	rf.lastApplied = end
	rf.mu.Unlock()

	for _, m := range msgs {
		rf.applyCh <- m
	}
}

// 返回当前日志尾部的真实下标（包含快照偏移）。
func (rf *Raft) lastLogIndexLocked() int {
	return rf.lastIncludedIndex + len(rf.log) - 1
}

// 将真实日志下标转换为日志切片下标。
func (rf *Raft) toOffsetLocked(index int) int {
	return index - rf.lastIncludedIndex
}

// 返回真实日志下标对应的任期。
func (rf *Raft) termAtLocked(index int) int {
	if index == rf.lastIncludedIndex {
		return rf.lastIncludedTerm
	}
	return rf.log[rf.toOffsetLocked(index)].Term
}

// 创建并初始化一个一致性节点。
// 包含：内存状态初始化、持久化恢复、后台协程启动。
func Make(peers []*labrpc.ClientEnd, me int,
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	// 初始化运行时状态。
	rf.currentTerm = 0
	rf.votedFor = -1
	rf.state = stateFollower
	rf.heartbeatInterval = 100 * time.Millisecond
	rf.log = []LogEntry{{Term: 0}}
	rf.commitIndex = 0
	rf.lastApplied = 0
	rf.lastIncludedIndex = 0
	rf.lastIncludedTerm = 0
	rf.snapshot = persister.ReadSnapshot()
	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))
	rf.applyCh = applyCh
	for i := range peers {
		rf.nextIndex[i] = 1
		rf.matchIndex[i] = 0
	}
	rf.resetElectionTimerLocked()

	// 从崩溃前的持久化状态恢复。
	rf.readPersist(persister.ReadRaftState())
	for i := range peers {
		rf.nextIndex[i] = rf.lastLogIndexLocked() + 1
		rf.matchIndex[i] = rf.lastIncludedIndex
	}
	rf.matchIndex[rf.me] = rf.lastLogIndexLocked()

	// 启动后台循环。
	go rf.ticker()

	return rf
}
