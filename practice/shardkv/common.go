package shardkv

import "hash/fnv"

//
// Sharded key/value server.
// Lots of replica groups, each running op-at-a-time paxos.
// Shardmaster decides which group serves each shard.
// Shardmaster may change shard assignment from time to time.
//
// TODO: Add any additional definitions needed by your implementation.
//

const (
	OK            = "OK"
	ErrNoKey      = "ErrNoKey"
	ErrWrongGroup = "ErrWrongGroup"
	ErrNotReady   = "ErrNotReady"
)

type Err string

type PutArgs struct {
	Key     string
	Value   string
	DoHash  bool
	Request int64
}

type PutReply struct {
	Err           Err
	PreviousValue string // For PutHash
}

type GetArgs struct {
	Key     string
	Request int64
}

type GetReply struct {
	Err   Err
	Value string
}

type FetchShardArgs struct {
	ConfigNum int
	Shards    []int
}

type FetchShardReply struct {
	Err     Err
	Data    map[string]string
	Results map[int64]PutReply
}

func hash(s string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(s))
	return h.Sum32()
}
