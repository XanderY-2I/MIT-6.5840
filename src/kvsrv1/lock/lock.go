package lock

import (
	"time"

	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
)

type Lock struct {
	ck   kvtest.IKVClerk
	name string
	id   string
}

func MakeLock(ck kvtest.IKVClerk, name string) *Lock {
	lk := &Lock{ck: ck, name: name}
	// 生成一个唯一的客户端 ID，用于标识谁持有了锁
	lk.id = kvtest.RandValue(8)
	return lk
}

func (lk *Lock) Acquire() {
	// 这是一个阻塞操作，必须循环直到成功
	for {
		val, version, err := lk.ck.Get(lk.name)

		if err == rpc.ErrNoKey {
			// 情况 1: 锁不存在，尝试以版本 0 创建
			putErr := lk.ck.Put(lk.name, lk.id, 0)
			if putErr == rpc.OK {
				return // 成功获得锁
			}
		} else if err == rpc.OK {
			// 情况 2: 锁已存在，检查是否为空闲状态
			if val == "" {
				putErr := lk.ck.Put(lk.name, lk.id, version)
				if putErr == rpc.OK {
					return // 成功获得锁
				}
			} else if val == lk.id {
				// 如果已经是自己持有的（重入），直接返回
				return
			}
		}

		// 如果失败（ErrVersion 或 锁被占用），休息一会再重试
		// 避免高频 RPC 请求给服务器造成巨大压力
		time.Sleep(50 * time.Millisecond)
	}
}

func (lk *Lock) Release() {
	for {
		val, version, err := lk.ck.Get(lk.name)

		// 如果锁本身就不存在，或者持有者不是我，说明不需要释放或已被抢占
		if err != rpc.OK || val != lk.id {
			return
		}

		// 尝试将锁的值清空
		putErr := lk.ck.Put(lk.name, "", version)

		// 如果成功（OK）或者因为重试导致的“可能成功”（ErrMaybe）
		// 都认为释放动作已完成
		if putErr == rpc.OK || putErr == rpc.ErrMaybe {
			return
		}

		// 如果是 ErrVersion，说明在我们 Get 和 Put 之间发生了并发变化
		// 继续循环重试直到确认释放
		time.Sleep(10 * time.Millisecond)
	}
}
