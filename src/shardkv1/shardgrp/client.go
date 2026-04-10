package shardgrp

import (
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp/shardrpc"
	tester "6.5840/tester1"
)

type Clerk struct {
	*tester.Clnt
	servers []string
	leader  int // last successful leader (index into servers[])
	// You can  add to this struct.
}

func MakeClerk(clnt *tester.Clnt, servers []string) *Clerk {
	ck := &Clerk{Clnt: clnt, servers: servers}
	return ck
}

func (ck *Clerk) Leader() int {
	return ck.leader
}

func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	for i := 0; i < len(ck.servers); i++ {
		srv := (ck.leader + i) % len(ck.servers)
		args := rpc.GetArgs{Key: key}
		reply := rpc.GetReply{}
		if ok := ck.Call(ck.servers[srv], "KVServer.Get", &args, &reply); !ok {
			continue
		}
		if reply.Err == rpc.ErrWrongLeader {
			continue
		}
		ck.leader = srv
		return reply.Value, reply.Version, reply.Err
	}
	time.Sleep(10 * time.Millisecond)
	return "", 0, rpc.ErrWrongLeader
}

func (ck *Clerk) Put(key string, value string, version rpc.Tversion) rpc.Err {
	attempts := 0
	for i := 0; i < len(ck.servers); i++ {
		srv := (ck.leader + i) % len(ck.servers)
		args := rpc.PutArgs{Key: key, Value: value, Version: version}
		reply := rpc.PutReply{}
		attempts++
		if ok := ck.Call(ck.servers[srv], "KVServer.Put", &args, &reply); !ok {
			continue
		}
		if reply.Err == rpc.ErrWrongLeader {
			continue
		}
		ck.leader = srv
		if reply.Err == rpc.ErrVersion {
			if attempts == 1 {
				return rpc.ErrVersion
			}
			return rpc.ErrMaybe
		}
		return reply.Err
	}
	time.Sleep(10 * time.Millisecond)
	return rpc.ErrWrongLeader
}

func (ck *Clerk) FreezeShard(s shardcfg.Tshid, num shardcfg.Tnum) ([]byte, rpc.Err) {
	for i := 0; i < len(ck.servers); i++ {
		srv := (ck.leader + i) % len(ck.servers)
		args := shardrpc.FreezeShardArgs{Shard: s, Num: num}
		reply := shardrpc.FreezeShardReply{}
		if ok := ck.Call(ck.servers[srv], "KVServer.FreezeShard", &args, &reply); !ok {
			continue
		}
		if reply.Err == rpc.ErrWrongLeader {
			continue
		}
		ck.leader = srv
		return reply.State, reply.Err
	}
	time.Sleep(10 * time.Millisecond)
	return nil, rpc.ErrWrongLeader
}

func (ck *Clerk) InstallShard(s shardcfg.Tshid, state []byte, num shardcfg.Tnum) rpc.Err {
	for i := 0; i < len(ck.servers); i++ {
		srv := (ck.leader + i) % len(ck.servers)
		args := shardrpc.InstallShardArgs{Shard: s, State: state, Num: num}
		reply := shardrpc.InstallShardReply{}
		if ok := ck.Call(ck.servers[srv], "KVServer.InstallShard", &args, &reply); !ok {
			continue
		}
		if reply.Err == rpc.ErrWrongLeader {
			continue
		}
		ck.leader = srv
		return reply.Err
	}
	time.Sleep(10 * time.Millisecond)
	return rpc.ErrWrongLeader
}

func (ck *Clerk) DeleteShard(s shardcfg.Tshid, num shardcfg.Tnum) rpc.Err {
	for i := 0; i < len(ck.servers); i++ {
		srv := (ck.leader + i) % len(ck.servers)
		args := shardrpc.DeleteShardArgs{Shard: s, Num: num}
		reply := shardrpc.DeleteShardReply{}
		if ok := ck.Call(ck.servers[srv], "KVServer.DeleteShard", &args, &reply); !ok {
			continue
		}
		if reply.Err == rpc.ErrWrongLeader {
			continue
		}
		ck.leader = srv
		return reply.Err
	}
	time.Sleep(10 * time.Millisecond)
	return rpc.ErrWrongLeader
}
