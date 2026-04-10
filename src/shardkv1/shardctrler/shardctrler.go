package shardctrler

//
// Shardctrler with InitConfig, Query, and ChangeConfigTo methods
//

import (
	"time"

	kvsrv "6.5840/kvsrv1"
	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp"
	tester "6.5840/tester1"
)

const (
	currentCfgKey = "shardctrler/current"
	nextCfgKey    = "shardctrler/next"
)

// ShardCtrler for the controller and kv clerk.
type ShardCtrler struct {
	clnt *tester.Clnt
	kvtest.IKVClerk

	killed int32 // set by Kill()

	// Your data here.
}

// Make a ShardCltler, which stores its state in a kvsrv.
func MakeShardCtrler(clnt *tester.Clnt) *ShardCtrler {
	sck := &ShardCtrler{clnt: clnt}
	srv := tester.ServerName(tester.GRP0, 0)
	sck.IKVClerk = kvsrv.MakeClerk(clnt, srv)
	// Your code here.
	return sck
}

// The tester calls InitController() before starting a new
// controller. In part A, this method doesn't need to do anything. In
// B and C, this method implements recovery.
func (sck *ShardCtrler) InitController() {
	cur, _, okCur := sck.readCfg(currentCfgKey)
	nxt, _, okNext := sck.readCfg(nextCfgKey)
	if !okNext {
		return
	}
	if !okCur || nxt.Num > cur.Num {
		sck.ChangeConfigTo(nxt)
	}
}

// Called once by the tester to supply the first configuration.  You
// can marshal ShardConfig into a string using shardcfg.String(), and
// then Put it in the kvsrv for the controller at version 0.  You can
// pick the key to name the configuration.  The initial configuration
// lists shardgrp shardcfg.Gid1 for all shards.
func (sck *ShardCtrler) InitConfig(cfg *shardcfg.ShardConfig) {
	for {
		err := sck.Put(currentCfgKey, cfg.String(), 0)
		if err == rpc.OK || err == rpc.ErrVersion {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Called by the tester to ask the controller to change the
// configuration from the current one to new.  While the controller
// changes the configuration it may be superseded by another
// controller.
func (sck *ShardCtrler) ChangeConfigTo(new *shardcfg.ShardConfig) {
	cur, curVer, okCur := sck.readCfg(currentCfgKey)
	if okCur && new.Num <= cur.Num {
		return
	}
	if !okCur {
		cur = shardcfg.MakeShardConfig()
		curVer = 0
	}

	if !sck.claimNext(new) {
		return
	}

	for sid := 0; sid < shardcfg.NShards; sid++ {
		if !sck.stillOwns(new) {
			return
		}

		sh := shardcfg.Tshid(sid)
		srcGid := cur.Shards[sid]
		dstGid := new.Shards[sid]
		if srcGid == dstGid {
			continue
		}

		var state []byte
		haveState := srcGid == 0
		if srcGid != 0 {
			srcSrv, ok := cur.Groups[srcGid]
			if ok {
				ck := shardgrp.MakeClerk(sck.clnt, srcSrv)
				for {
					if !sck.stillOwns(new) {
						return
					}
					st, err := ck.FreezeShard(sh, new.Num)
					if err == rpc.OK {
						state = st
						haveState = true
						break
					}
					if err == rpc.ErrWrongGroup {
						// 该分片很可能已被其他控制器推进完成，
						// 不再对该分片执行 install/delete，避免覆盖目标组数据。
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
		}

		if !haveState {
			continue
		}

		if dstGid != 0 {
			dstSrv, ok := new.Groups[dstGid]
			if ok {
				ck := shardgrp.MakeClerk(sck.clnt, dstSrv)
				for {
					if !sck.stillOwns(new) {
						return
					}
					err := ck.InstallShard(sh, state, new.Num)
					if err == rpc.OK || err == rpc.ErrWrongGroup {
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
		}

		if srcGid != 0 {
			srcSrv, ok := cur.Groups[srcGid]
			if ok {
				ck := shardgrp.MakeClerk(sck.clnt, srcSrv)
				for {
					if !sck.stillOwns(new) {
						return
					}
					err := ck.DeleteShard(sh, new.Num)
					if err == rpc.OK || err == rpc.ErrWrongGroup {
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
		}
	}

	for {
		if !sck.stillOwns(new) {
			return
		}
		err := sck.Put(currentCfgKey, new.String(), curVer)
		if err == rpc.OK {
			return
		}
		if err == rpc.ErrVersion {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (sck *ShardCtrler) claimNext(new *shardcfg.ShardConfig) bool {
	for {
		nxt, ver, ok := sck.readCfg(nextCfgKey)
		if !ok {
			err := sck.Put(nextCfgKey, new.String(), 0)
			if err == rpc.OK {
				return true
			}
			if err == rpc.ErrVersion {
				continue
			}
			time.Sleep(10 * time.Millisecond)
			continue
		}

		if nxt.Num > new.Num {
			return false
		}
		if nxt.Num == new.Num {
			return nxt.String() == new.String()
		}

		err := sck.Put(nextCfgKey, new.String(), ver)
		if err == rpc.OK {
			return true
		}
		if err == rpc.ErrVersion {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (sck *ShardCtrler) stillOwns(new *shardcfg.ShardConfig) bool {
	cur, _, okCur := sck.readCfg(currentCfgKey)
	if okCur && cur.Num >= new.Num {
		return false
	}
	nxt, _, okNext := sck.readCfg(nextCfgKey)
	if !okNext {
		return false
	}
	return nxt.Num == new.Num && nxt.String() == new.String()
}

// Return the current configuration
func (sck *ShardCtrler) Query() *shardcfg.ShardConfig {
	if cfg, _, ok := sck.readCfg(currentCfgKey); ok {
		return cfg
	}
	return shardcfg.MakeShardConfig()
}

func (sck *ShardCtrler) readCfg(key string) (*shardcfg.ShardConfig, rpc.Tversion, bool) {
	for {
		v, ver, err := sck.Get(key)
		if err == rpc.OK {
			return shardcfg.FromString(v), ver, true
		}
		if err == rpc.ErrNoKey {
			return nil, 0, false
		}
		time.Sleep(10 * time.Millisecond)
	}
}
