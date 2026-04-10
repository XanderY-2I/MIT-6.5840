package shardgrp

import (
	"bytes"
	"sync"

	"6.5840/kvraft1/rsm"
	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp/shardrpc"
	tester "6.5840/tester1"
)

const (
	ENVKEY = "65840ENV"
)

type KVServer struct {
	me  int
	rsm *rsm.RSM
	gid tester.Tgid

	mu      sync.Mutex
	data    map[shardcfg.Tshid]map[string]KVRecord
	state   map[shardcfg.Tshid]int
	seenNum map[shardcfg.Tshid]shardcfg.Tnum
}

const (
	shardNoOwn = iota
	shardServing
	shardFrozen
)

type KVRecord struct {
	Value   string
	Version rpc.Tversion
}

type FreezeResult struct {
	State []byte
	Err   rpc.Err
}

type InstallResult struct {
	Err rpc.Err
}

type DeleteResult struct {
	Err rpc.Err
}

type snapState struct {
	Data    map[shardcfg.Tshid]map[string]KVRecord
	State   map[shardcfg.Tshid]int
	SeenNum map[shardcfg.Tshid]shardcfg.Tnum
}

func (kv *KVServer) DoOp(req any) any {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	switch args := req.(type) {
	case rpc.GetArgs:
		reply := rpc.GetReply{}
		sh := shardcfg.Key2Shard(args.Key)
		if kv.state[sh] != shardServing {
			reply.Err = rpc.ErrWrongGroup
			return reply
		}
		rec, ok := kv.data[sh][args.Key]
		if !ok {
			reply.Err = rpc.ErrNoKey
			return reply
		}
		reply.Value = rec.Value
		reply.Version = rec.Version
		reply.Err = rpc.OK
		return reply

	case rpc.PutArgs:
		reply := rpc.PutReply{}
		sh := shardcfg.Key2Shard(args.Key)
		if kv.state[sh] != shardServing {
			reply.Err = rpc.ErrWrongGroup
			return reply
		}
		rec, ok := kv.data[sh][args.Key]
		if !ok {
			if args.Version == 0 {
				kv.data[sh][args.Key] = KVRecord{Value: args.Value, Version: 1}
				reply.Err = rpc.OK
			} else {
				reply.Err = rpc.ErrNoKey
			}
			return reply
		}
		if rec.Version == args.Version {
			kv.data[sh][args.Key] = KVRecord{Value: args.Value, Version: rec.Version + 1}
			reply.Err = rpc.OK
		} else {
			reply.Err = rpc.ErrVersion
		}
		return reply

	case shardrpc.FreezeShardArgs:
		if args.Num < kv.seenNum[args.Shard] {
			return FreezeResult{Err: rpc.ErrWrongGroup}
		}
		if args.Num > kv.seenNum[args.Shard] {
			kv.seenNum[args.Shard] = args.Num
			if kv.state[args.Shard] == shardServing {
				kv.state[args.Shard] = shardFrozen
			}
		}
		if kv.state[args.Shard] == shardNoOwn {
			return FreezeResult{Err: rpc.ErrWrongGroup}
		}
		st := encodeShard(kv.data[args.Shard])
		return FreezeResult{State: st, Err: rpc.OK}

	case shardrpc.InstallShardArgs:
		if args.Num < kv.seenNum[args.Shard] {
			return InstallResult{Err: rpc.ErrWrongGroup}
		}
		if args.Num == kv.seenNum[args.Shard] && kv.state[args.Shard] == shardServing {
			// Duplicate install for the same config should be a no-op.
			// Overwriting would lose writes that happened after the first install.
			return InstallResult{Err: rpc.OK}
		}
		if args.Num > kv.seenNum[args.Shard] {
			kv.seenNum[args.Shard] = args.Num
		}
		kv.data[args.Shard] = decodeShard(args.State)
		kv.state[args.Shard] = shardServing
		return InstallResult{Err: rpc.OK}

	case shardrpc.DeleteShardArgs:
		if args.Num < kv.seenNum[args.Shard] {
			return DeleteResult{Err: rpc.ErrWrongGroup}
		}
		if args.Num > kv.seenNum[args.Shard] {
			kv.seenNum[args.Shard] = args.Num
		}
		kv.data[args.Shard] = map[string]KVRecord{}
		kv.state[args.Shard] = shardNoOwn
		return DeleteResult{Err: rpc.OK}
	}

	return nil
}

func (kv *KVServer) Snapshot() []byte {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	_ = e.Encode(snapState{Data: kv.data, State: kv.state, SeenNum: kv.seenNum})
	return w.Bytes()
}

func (kv *KVServer) Restore(data []byte) {
	if len(data) == 0 {
		return
	}
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	st := snapState{}
	if d.Decode(&st) != nil {
		return
	}
	kv.mu.Lock()
	kv.data = st.Data
	kv.state = st.State
	kv.seenNum = st.SeenNum
	kv.mu.Unlock()
}

func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	err, rep := kv.rsm.Submit(*args)
	if err != rpc.OK {
		reply.Err = err
		return
	}
	*reply = rep.(rpc.GetReply)
}

func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	err, rep := kv.rsm.Submit(*args)
	if err != rpc.OK {
		reply.Err = err
		return
	}
	*reply = rep.(rpc.PutReply)
}

// Freeze the specified shard (i.e., reject future Get/Puts for this
// shard) and return the key/values stored in that shard.
func (kv *KVServer) FreezeShard(args *shardrpc.FreezeShardArgs, reply *shardrpc.FreezeShardReply) {
	err, rep := kv.rsm.Submit(*args)
	if err != rpc.OK {
		reply.Err = err
		return
	}
	r := rep.(FreezeResult)
	reply.State = r.State
	reply.Err = r.Err
	reply.Num = args.Num
}

// Install the supplied state for the specified shard.
func (kv *KVServer) InstallShard(args *shardrpc.InstallShardArgs, reply *shardrpc.InstallShardReply) {
	err, rep := kv.rsm.Submit(*args)
	if err != rpc.OK {
		reply.Err = err
		return
	}
	reply.Err = rep.(InstallResult).Err
}

// Delete the specified shard.
func (kv *KVServer) DeleteShard(args *shardrpc.DeleteShardArgs, reply *shardrpc.DeleteShardReply) {
	err, rep := kv.rsm.Submit(*args)
	if err != rpc.OK {
		reply.Err = err
		return
	}
	reply.Err = rep.(DeleteResult).Err
}

// StartShardServerGrp starts a server for shardgrp `gid`.
//
// StartShardServerGrp() and MakeRSM() must return quickly, so they should
// start goroutines for any long-running work.
func StartServerShardGrp(servers []*labrpc.ClientEnd, gid tester.Tgid, me int, persister *tester.Persister, maxraftstate int) []any {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(rpc.PutArgs{})
	labgob.Register(rpc.GetArgs{})
	labgob.Register(shardrpc.FreezeShardArgs{})
	labgob.Register(shardrpc.InstallShardArgs{})
	labgob.Register(shardrpc.DeleteShardArgs{})
	labgob.Register(rsm.Op{})
	labgob.Register(rpc.PutReply{})
	labgob.Register(rpc.GetReply{})
	labgob.Register(FreezeResult{})
	labgob.Register(InstallResult{})
	labgob.Register(DeleteResult{})
	labgob.Register(KVRecord{})
	labgob.Register(snapState{})

	kv := &KVServer{gid: gid, me: me}
	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)
	kv.data = map[shardcfg.Tshid]map[string]KVRecord{}
	kv.state = map[shardcfg.Tshid]int{}
	kv.seenNum = map[shardcfg.Tshid]shardcfg.Tnum{}
	for sid := 0; sid < shardcfg.NShards; sid++ {
		sh := shardcfg.Tshid(sid)
		kv.data[sh] = map[string]KVRecord{}
		kv.state[sh] = shardNoOwn
		kv.seenNum[sh] = 0
	}
	if gid == shardcfg.Gid1 {
		for sid := 0; sid < shardcfg.NShards; sid++ {
			kv.state[shardcfg.Tshid(sid)] = shardServing
		}
	}

	return []any{kv, kv.rsm.Raft()}
}

func encodeShard(m map[string]KVRecord) []byte {
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	cp := map[string]KVRecord{}
	for k, v := range m {
		cp[k] = v
	}
	_ = e.Encode(cp)
	return w.Bytes()
}

func decodeShard(data []byte) map[string]KVRecord {
	if len(data) == 0 {
		return map[string]KVRecord{}
	}
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	m := map[string]KVRecord{}
	if d.Decode(&m) != nil {
		return map[string]KVRecord{}
	}
	return m
}

func NewServer(tc *tester.TesterClnt, ends []*labrpc.ClientEnd, grp tester.Tgid, srv int, persister *tester.Persister) []any {
	return StartServerShardGrp(ends, grp, srv, persister, tester.MaxRaftState)
}
