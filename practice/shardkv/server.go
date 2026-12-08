package shardkv

import "coms4113/hw4/src/paxos"
import "coms4113/hw4/src/shardmaster"
import "encoding/gob"
import "fmt"
import "log"
import "math/rand"
import "net"
import "net/rpc"
import "os"
import "strconv"
import "sync"
import "syscall"
import "time"

const Debug = 0

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug > 0 {
		log.Printf(format, a...)
	}
	return
}

type Op struct {
	Type    string
	Source  int
	ID      int64
	Key     string
	Value   string
	DoHash  bool
	Config  shardmaster.Config
	Data    map[string]string
	Results map[int64]PutReply
}

type operationResult struct {
	Err           Err
	Value         string
	PreviousValue string
}

type transferSnapshot struct {
	Shards  map[int]map[string]string
	Results map[int64]PutReply
}

type ShardKV struct {
	mu         sync.Mutex
	l          net.Listener
	me         int
	dead       bool // for testing
	unreliable bool // for testing
	sm         *shardmaster.Clerk
	px         *paxos.Paxos

	gid int64 // my replica group ID

	config     shardmaster.Config
	pending    shardmaster.Config
	pendingNum int
	data       map[string]string
	results    map[int64]PutReply
	exports    map[int]transferSnapshot
	nextSeq    int
	nextID     int64
}

func cloneConfig(config shardmaster.Config) shardmaster.Config {
	result := shardmaster.Config{Num: config.Num, Shards: config.Shards}
	result.Groups = make(map[int64][]string)
	for gid, servers := range config.Groups {
		result.Groups[gid] = append([]string(nil), servers...)
	}
	return result
}

func cloneResults(results map[int64]PutReply) map[int64]PutReply {
	copy := make(map[int64]PutReply)
	for request, result := range results {
		copy[request] = result
	}
	return copy
}

func sameOperation(first Op, second Op) bool {
	return first.Type == second.Type && first.Source == second.Source && first.ID == second.ID
}

func (kv *ShardKV) wait(seq int, op Op) Op {
	delay := 10 * time.Millisecond
	for {
		decided, value := kv.px.Status(seq)
		if decided {
			return value.(Op)
		}
		kv.px.Start(seq, op)
		time.Sleep(delay)
		if delay < time.Second {
			delay *= 2
		}
	}
}

func (kv *ShardKV) owns(shard int) bool {
	if kv.config.Shards[shard] != kv.gid {
		return false
	}
	return kv.pendingNum == 0 || kv.pending.Shards[shard] == kv.gid
}

func (kv *ShardKV) freeze(config shardmaster.Config) {
	if config.Num != kv.config.Num+1 || kv.pendingNum == config.Num {
		return
	}

	snapshot := transferSnapshot{
		Shards:  make(map[int]map[string]string),
		Results: cloneResults(kv.results),
	}
	for shard, oldGID := range kv.config.Shards {
		if oldGID == kv.gid && config.Shards[shard] != kv.gid {
			snapshot.Shards[shard] = make(map[string]string)
		}
	}
	for key, value := range kv.data {
		shard := key2shard(key)
		if data, exists := snapshot.Shards[shard]; exists {
			data[key] = value
		}
	}

	kv.exports[config.Num] = snapshot
	kv.pending = cloneConfig(config)
	kv.pendingNum = config.Num
}

func (kv *ShardKV) install(op Op) {
	if op.Config.Num != kv.config.Num+1 || kv.pendingNum != op.Config.Num {
		return
	}
	for key, value := range op.Data {
		kv.data[key] = value
	}
	for request, result := range op.Results {
		if _, exists := kv.results[request]; !exists {
			kv.results[request] = result
		}
	}
	kv.config = cloneConfig(op.Config)
	kv.pending = shardmaster.Config{}
	kv.pendingNum = 0
}

func (kv *ShardKV) apply(op Op) operationResult {
	switch op.Type {
	case "Freeze":
		kv.freeze(op.Config)
		return operationResult{Err: OK}
	case "Install":
		kv.install(op)
		return operationResult{Err: OK}
	}

	shard := key2shard(op.Key)
	if !kv.owns(shard) {
		return operationResult{Err: ErrWrongGroup}
	}

	if op.Type == "Get" {
		value, exists := kv.data[op.Key]
		if !exists {
			return operationResult{Err: ErrNoKey}
		}
		return operationResult{Err: OK, Value: value}
	}

	if result, duplicate := kv.results[op.ID]; duplicate {
		return operationResult{Err: result.Err, PreviousValue: result.PreviousValue}
	}

	previous := kv.data[op.Key]
	value := op.Value
	reply := PutReply{Err: OK}
	if op.DoHash {
		value = strconv.Itoa(int(hash(previous + op.Value)))
		reply.PreviousValue = previous
	}
	kv.data[op.Key] = value
	kv.results[op.ID] = reply
	return operationResult{Err: OK, PreviousValue: reply.PreviousValue}
}

func (kv *ShardKV) run(op Op) operationResult {
	for {
		seq := kv.nextSeq
		chosen := kv.wait(seq, op)
		result := kv.apply(chosen)
		kv.px.Done(seq)
		kv.nextSeq++
		if sameOperation(chosen, op) {
			return result
		}
	}
}

func (kv *ShardKV) internalOperation(kind string) Op {
	op := Op{Type: kind, Source: kv.me, ID: kv.nextID}
	kv.nextID++
	return op
}

func (kv *ShardKV) Get(args *GetArgs, reply *GetReply) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	result := kv.run(Op{Type: "Get", Source: -1, ID: args.Request, Key: args.Key})
	reply.Err = result.Err
	reply.Value = result.Value
	return nil
}

func (kv *ShardKV) Put(args *PutArgs, reply *PutReply) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	result := kv.run(Op{
		Type:   "Put",
		Source: -1,
		ID:     args.Request,
		Key:    args.Key,
		Value:  args.Value,
		DoHash: args.DoHash,
	})
	reply.Err = result.Err
	reply.PreviousValue = result.PreviousValue
	return nil
}

func (kv *ShardKV) FetchShard(args *FetchShardArgs, reply *FetchShardReply) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	snapshot, exists := kv.exports[args.ConfigNum]
	if !exists {
		reply.Err = ErrNotReady
		return nil
	}

	reply.Err = OK
	reply.Data = make(map[string]string)
	for _, shard := range args.Shards {
		for key, value := range snapshot.Shards[shard] {
			reply.Data[key] = value
		}
	}
	reply.Results = cloneResults(snapshot.Results)
	return nil
}

func (kv *ShardKV) fetch(config shardmaster.Config, next shardmaster.Config) (map[string]string, map[int64]PutReply, bool) {
	byGroup := make(map[int64][]int)
	for shard, newGID := range next.Shards {
		oldGID := config.Shards[shard]
		if newGID == kv.gid && oldGID != kv.gid && oldGID != 0 {
			byGroup[oldGID] = append(byGroup[oldGID], shard)
		}
	}

	data := make(map[string]string)
	results := make(map[int64]PutReply)
	for gid, shards := range byGroup {
		args := &FetchShardArgs{ConfigNum: next.Num, Shards: shards}
		received := false
		for _, server := range config.Groups[gid] {
			var reply FetchShardReply
			if call(server, "ShardKV.FetchShard", args, &reply) && reply.Err == OK {
				for key, value := range reply.Data {
					data[key] = value
				}
				for request, result := range reply.Results {
					if _, exists := results[request]; !exists {
						results[request] = result
					}
				}
				received = true
				break
			}
		}
		if !received {
			return nil, nil, false
		}
	}
	return data, results, true
}

// Ask the shardmaster if there's a new configuration;
// if so, re-configure.
func (kv *ShardKV) tick() {
	kv.mu.Lock()
	current := cloneConfig(kv.config)
	pending := kv.pendingNum
	kv.mu.Unlock()

	next := kv.sm.Query(current.Num + 1)
	if next.Num != current.Num+1 {
		return
	}

	if pending != next.Num {
		kv.mu.Lock()
		if kv.config.Num == current.Num && kv.pendingNum != next.Num {
			op := kv.internalOperation("Freeze")
			op.Config = cloneConfig(next)
			kv.run(op)
		}
		kv.mu.Unlock()
	}

	data, results, ready := kv.fetch(current, next)
	if !ready {
		return
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.config.Num != current.Num || kv.pendingNum != next.Num {
		return
	}
	op := kv.internalOperation("Install")
	op.Config = cloneConfig(next)
	op.Data = data
	op.Results = results
	kv.run(op)
}

// tell the server to shut itself down.
func (kv *ShardKV) kill() {
	kv.dead = true
	kv.l.Close()
	kv.px.Kill()
}

// Start a shardkv server.
// gid is the ID of the server's replica group.
// shardmasters[] contains the ports of the
//
//	servers that implement the shardmaster.
//
// servers[] contains the ports of the servers
//
//	in this replica group.
//
// Me is the index of this server in servers[].
func StartServer(gid int64, shardmasters []string,
	servers []string, me int) *ShardKV {
	gob.Register(Op{})

	kv := new(ShardKV)
	kv.me = me
	kv.gid = gid
	kv.sm = shardmaster.MakeClerk(shardmasters)

	kv.config.Groups = make(map[int64][]string)
	kv.data = make(map[string]string)
	kv.results = make(map[int64]PutReply)
	kv.exports = make(map[int]transferSnapshot)

	rpcs := rpc.NewServer()
	rpcs.Register(kv)

	kv.px = paxos.Make(servers, me, rpcs)

	os.Remove(servers[me])
	l, e := net.Listen("unix", servers[me])
	if e != nil {
		log.Fatal("listen error: ", e)
	}
	kv.l = l

	// please do not change any of the following code,
	// or do anything to subvert it.

	go func() {
		for kv.dead == false {
			conn, err := kv.l.Accept()
			if err == nil && kv.dead == false {
				if kv.unreliable && (rand.Int63()%1000) < 100 {
					// discard the request.
					conn.Close()
				} else if kv.unreliable && (rand.Int63()%1000) < 200 {
					// process the request but force discard of reply.
					c1 := conn.(*net.UnixConn)
					f, _ := c1.File()
					err := syscall.Shutdown(int(f.Fd()), syscall.SHUT_WR)
					if err != nil {
						fmt.Printf("shutdown: %v\n", err)
					}
					go rpcs.ServeConn(conn)
				} else {
					go rpcs.ServeConn(conn)
				}
			} else if err == nil {
				conn.Close()
			}
			if err != nil && kv.dead == false {
				fmt.Printf("ShardKV(%v) accept: %v\n", me, err.Error())
				kv.kill()
			}
		}
	}()

	go func() {
		for kv.dead == false {
			kv.tick()
			time.Sleep(250 * time.Millisecond)
		}
	}()

	return kv
}
