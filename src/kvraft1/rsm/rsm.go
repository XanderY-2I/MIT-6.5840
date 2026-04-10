package rsm

import (
	"sync"
	"sync/atomic"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/labrpc"
	raft "6.5840/raft1"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

type Op struct {
	Me  int
	Id  int64
	Req any
}

// A server (i.e., ../server.go) that wants to replicate itself calls
// MakeRSM and must implement the StateMachine interface.  This
// interface allows the rsm package to interact with the server for
// server-specific operations: the server must implement DoOp to
// execute an operation (e.g., a Get or Put request), and
// Snapshot/Restore to snapshot and restore the server's state.
type StateMachine interface {
	DoOp(any) any
	Snapshot() []byte
	Restore([]byte)
}

type RSM struct {
	mu           sync.Mutex
	me           int
	rf           raftapi.Raft
	applyCh      chan raftapi.ApplyMsg
	maxraftstate int // snapshot if log grows this big
	sm           StateMachine
	nextOpId     int64
	pendingByIdx map[int]pendingReq
	shutdown     bool
}

type pendingReq struct {
	opId int64
	term int
	ch   chan submitResult
}

type submitResult struct {
	err rpc.Err
	rep any
}

// servers[] contains the ports of the set of
// servers that will cooperate via Raft to
// form the fault-tolerant key/value service.
//
// me is the index of the current server in servers[].
//
// the k/v server should store snapshots through the underlying Raft
// implementation, which should call persister.SaveStateAndSnapshot() to
// atomically save the Raft state along with the snapshot.
// The RSM should snapshot when Raft's saved state exceeds maxraftstate bytes,
// in order to allow Raft to garbage-collect its log. if maxraftstate is -1,
// you don't need to snapshot.
//
// MakeRSM() must return quickly, so it should start goroutines for
// any long-running work.
func MakeRSM(servers []*labrpc.ClientEnd, me int, persister *tester.Persister, maxraftstate int, sm StateMachine) *RSM {
	rsm := &RSM{
		me:           me,
		maxraftstate: maxraftstate,
		applyCh:      make(chan raftapi.ApplyMsg),
		sm:           sm,
		pendingByIdx: make(map[int]pendingReq),
		nextOpId:     (time.Now().UnixNano() << 8) | int64(me),
	}
	if !tester.UseRaftStateMachine {
		rsm.rf = raft.Make(servers, me, persister, rsm.applyCh)
	}
	if snap := persister.ReadSnapshot(); len(snap) > 0 {
		rsm.sm.Restore(snap)
	}
	go rsm.reader()
	return rsm
}

func (rsm *RSM) Raft() raftapi.Raft {
	return rsm.rf
}

// Submit a command to Raft, and wait for it to be committed.  It
// should return ErrWrongLeader if client should find new leader and
// try again.
func (rsm *RSM) Submit(req any) (rpc.Err, any) {

	id := atomic.AddInt64(&rsm.nextOpId, 1)
	op := Op{Me: rsm.me, Id: id, Req: req}

	index, term, isLeader := rsm.rf.Start(op)
	if !isLeader {
		return rpc.ErrWrongLeader, nil
	}

	resCh := make(chan submitResult, 1)
	rsm.mu.Lock()
	if rsm.shutdown {
		rsm.mu.Unlock()
		return rpc.ErrWrongLeader, nil
	}
	rsm.pendingByIdx[index] = pendingReq{opId: id, term: term, ch: resCh}
	rsm.mu.Unlock()

	for {
		select {
		case res := <-resCh:
			return res.err, res.rep
		case <-time.After(10 * time.Millisecond):
			curTerm, curLeader := rsm.rf.GetState()
			if !curLeader || curTerm != term {
				rsm.mu.Lock()
				if p, ok := rsm.pendingByIdx[index]; ok && p.opId == id {
					delete(rsm.pendingByIdx, index)
				}
				dead := rsm.shutdown
				rsm.mu.Unlock()
				if dead {
					return rpc.ErrWrongLeader, nil
				}
				return rpc.ErrWrongLeader, nil
			}

			rsm.mu.Lock()
			dead := rsm.shutdown
			rsm.mu.Unlock()
			if dead {
				return rpc.ErrWrongLeader, nil
			}
		}
	}
}

func (rsm *RSM) reader() {
	for m := range rsm.applyCh {
		if m.SnapshotValid {
			rsm.sm.Restore(m.Snapshot)
			continue
		}
		if !m.CommandValid {
			continue
		}

		op, ok := m.Command.(Op)
		if !ok {
			continue
		}

		rep := rsm.sm.DoOp(op.Req)

		rsm.mu.Lock()
		if p, ok := rsm.pendingByIdx[m.CommandIndex]; ok {
			if p.opId == op.Id {
				p.ch <- submitResult{err: rpc.OK, rep: rep}
			} else {
				p.ch <- submitResult{err: rpc.ErrWrongLeader, rep: nil}
			}
			delete(rsm.pendingByIdx, m.CommandIndex)
		}
		rsm.mu.Unlock()

		if rsm.maxraftstate != -1 && rsm.rf.PersistBytes() >= rsm.maxraftstate {
			rsm.rf.Snapshot(m.CommandIndex, rsm.sm.Snapshot())
		}
	}

	rsm.mu.Lock()
	rsm.shutdown = true
	for idx, p := range rsm.pendingByIdx {
		p.ch <- submitResult{err: rpc.ErrWrongLeader, rep: nil}
		delete(rsm.pendingByIdx, idx)
	}
	rsm.mu.Unlock()
}
