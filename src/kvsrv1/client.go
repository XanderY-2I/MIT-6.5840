package kvsrv

import (
	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
	tester "6.5840/tester1"
	"time"
)

// Clerk 表示客户端对象
// 每个 Clerk 负责与某一个 KVServer 进行 RPC 通信
type Clerk struct {
	clnt   *tester.Clnt // RPC 客户端，用于发送 RPC 请求
	server string       // 服务器名称（RPC 目标）
}

// MakeClerk 创建一个新的 Clerk 客户端
// clnt: RPC 客户端通信对象
// server: 要连接的服务器名
func MakeClerk(clnt *tester.Clnt, server string) kvtest.IKVClerk {
	ck := &Clerk{clnt: clnt, server: server}
	return ck
}

// Get 从服务器获取指定 key 的 value 和 version
func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	for {
		args := &rpc.GetArgs{Key: key}
		reply := &rpc.GetReply{}

		ok := ck.clnt.Call(ck.server, "KVServer.Get", args, reply)
		if ok {
			return reply.Value, reply.Version, reply.Err
		}
		// RPC 失败，等待后重试
		time.Sleep(100 * time.Millisecond)
	}
}

// Put 用于更新 key 对应的 value
func (ck *Clerk) Put(key, value string, version rpc.Tversion) rpc.Err {
	firstAttempt := true
	for {
		args := &rpc.PutArgs{
			Key:     key,
			Value:   value,
			Version: version,
		}
		reply := &rpc.PutReply{}

		ok := ck.clnt.Call(ck.server, "KVServer.Put", args, reply)
		if ok {
			// 如果不是第一次尝试，且服务器返回版本错误
			if !firstAttempt && reply.Err == rpc.ErrVersion {
				return rpc.ErrMaybe
			}
			return reply.Err
		}

		// RPC 失败（ok == false），标记后续为重试状态
		firstAttempt = false
		time.Sleep(100 * time.Millisecond)
	}
}
