package kvsrv

import (
	"log"
	"sync"

	"6.5840/kvsrv1/rpc"
	"6.5840/labrpc"
	tester "6.5840/tester1"
)

const Debug = false

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug {
		log.Printf(format, a...)
	}
	return
}

type KVServer struct {
	mu sync.Mutex

	// 修正点：将 uint64 改为 rpc.Tversion，确保类型一致
	data map[string]struct {
		value   string
		version rpc.Tversion
	}
}

func MakeKVServer() *KVServer {
	kv := &KVServer{}
	// 修正点：初始化时也对应修改类型
	kv.data = make(map[string]struct {
		value   string
		version rpc.Tversion
	})
	return kv
}

func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	entry, ok := kv.data[args.Key]
	if !ok {
		reply.Err = rpc.ErrNoKey
		return
	}

	reply.Value = entry.value
	reply.Version = entry.version // 现在类型一致了
	reply.Err = rpc.OK
}

func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	entry, ok := kv.data[args.Key]

	if !ok {
		if args.Version == 0 {
			kv.data[args.Key] = struct {
				value   string
				version rpc.Tversion
			}{args.Value, 1}
			reply.Err = rpc.OK
		} else {
			reply.Err = rpc.ErrNoKey
		}
		return
	}

	// 修正点：现在 entry.version 和 args.Version 都是 rpc.Tversion 类型，可以比较
	if entry.version == args.Version {
		kv.data[args.Key] = struct {
			value   string
			version rpc.Tversion
		}{args.Value, entry.version + 1}
		reply.Err = rpc.OK
	} else {
		reply.Err = rpc.ErrVersion
	}
}

func StartKVServer(tc *tester.TesterClnt, ends []*labrpc.ClientEnd, gid tester.Tgid, srv int, persister *tester.Persister) []any {
	kv := MakeKVServer()
	return []any{kv}
}
