package core

import (
	"log"
	"math/rand"
	"net"
	"net/http"
	"net/rpc"
	"strconv"
	"sync"
	"time"

	"nis3355/mylogger"
	"nis3355/myrpc"
)

type Consensus struct {
	id          uint8
	n           uint8
	f           uint8
	leader      uint8
	port        uint64
	seq         uint64
	max_decided uint64

	instanceLog *InstanceLog
	logger      *mylogger.MyLogger

	peers          []*myrpc.ClientEnd
	broadcastPeers map[int]struct{}

	proposeChan   chan struct{}
	leaderChan    chan struct{}
	timeoutChan   chan struct{}
	newLeaderChan chan struct{}
	readEndChan   chan struct{}
	msgChan       chan *myrpc.ConsensusMsg
	endChan       chan struct{}
	nodeEndChan   chan struct{}

	timeout        int
	interval       uint64
	testTime       int
	decided        map[uint64]*Instance
	instances      map[uint64]*Instance
	instanceBuffer map[uint64]*Instance

	mu sync.Mutex

	accepted    map[uint64][]byte
	proposeData map[uint64][]byte
	ackSet      map[uint64]map[uint8]struct{}

	// leader catch-up (READ/GATHER)
	reading          bool
	gatherSet        map[uint8]struct{}
	gatheredValues   map[uint64][]byte
	recoverMaxSeq    int64
	recoverAnnounced bool
}

func InitConsensus(config *Configuration, timeout int, interval int, testTime int, nodeEndChan chan struct{}) *Consensus {
	rand.Seed(time.Now().UnixNano())
	c := &Consensus{
		id:          config.Id,
		n:           config.N,
		f:           config.F,
		leader:      0,
		port:        config.Port,
		seq:         0,
		max_decided: 0,
		instanceLog: InitInstanceLog(config.Id, config.DataSize),
		logger:      mylogger.InitLogger("node", config.Id),

		peers:          make([]*myrpc.ClientEnd, 0),
		broadcastPeers: make(map[int]struct{}),

		proposeChan:   make(chan struct{}, 1024),
		leaderChan:    make(chan struct{}, 10),
		timeoutChan:   make(chan struct{}, 10),
		newLeaderChan: make(chan struct{}, 10),
		readEndChan:   make(chan struct{}, 10),
		msgChan:       make(chan *myrpc.ConsensusMsg, 1024),
		endChan:       make(chan struct{}, 10),
		nodeEndChan:   nodeEndChan,

		timeout:        timeout,
		interval:       uint64(interval),
		testTime:       testTime,
		decided:        make(map[uint64]*Instance),
		instances:      make(map[uint64]*Instance),
		instanceBuffer: make(map[uint64]*Instance),

		accepted:       make(map[uint64][]byte),
		proposeData:    make(map[uint64][]byte),
		ackSet:         make(map[uint64]map[uint8]struct{}),
		gatherSet:      make(map[uint8]struct{}),
		gatheredValues: make(map[uint64][]byte),
		recoverMaxSeq:  -1,
	}

	for _, peer := range config.Committee {
		clientEnd := &myrpc.ClientEnd{Port: uint64(peer)}
		c.peers = append(c.peers, clientEnd)
	}
	for _, peer := range config.BCPeers {
		c.broadcastPeers[int(peer)] = struct{}{}
	}

	go c.serve()
	return c
}

func (c *Consensus) serve() {
	rpc.Register(c)
	rpc.HandleHTTP()
	l, e := net.Listen("tcp", ":"+strconv.Itoa(int(c.port)))
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

func (c *Consensus) OnReceiveMessage(args *myrpc.ConsensusMsg, reply *myrpc.ConsensusMsgReply) error {
	c.logger.DPrintf("Invoke RpcExample: receive message from %v at %v", args.From, time.Now().Nanosecond())
	c.msgChan <- args
	return nil
}

func (c *Consensus) sendMessage(msg *myrpc.ConsensusMsg, id int) {
	reply := &myrpc.ConsensusMsgReply{}
	c.peers[id].Call("Consensus.OnReceiveMessage", msg, reply)
}

func (c *Consensus) broadcastMessage(msg *myrpc.ConsensusMsg) {
	reply := &myrpc.ConsensusMsgReply{}
	for id := range c.peers {
		if _, ok := c.broadcastPeers[id]; ok {
			c.peers[id].Call("Consensus.OnReceiveMessage", msg, reply)
		}
	}
}

func (c *Consensus) handleMsg(msg *myrpc.ConsensusMsg) {
	switch msg.Type {
	case myrpc.READ:
		c.handleRead(msg)
	case myrpc.GATHER:
		c.handleGather(msg)
	case myrpc.IMPOSE:
		c.handleImpose(msg)
	case myrpc.ACK:
		c.handleAck(msg)
	case myrpc.DECIDE:
		c.handleDecide(msg)

	}
}

func (c *Consensus) handleRead(msg *myrpc.ConsensusMsg) {

	g := &myrpc.ConsensusMsg{
		Type:   myrpc.GATHER,
		Sender: c.id,
		From:   msg.From,
	}

	c.mu.Lock()
	for seq, inst := range c.decided {
		g.Seqs = append(g.Seqs, seq)
		g.Datas = append(g.Datas, inst.Data)
	}
	c.mu.Unlock()

	c.sendMessage(g, int(msg.From))
}

func (c *Consensus) handleGather(msg *myrpc.ConsensusMsg) {
	// only leader handles gather
	if c.id != c.leader || msg.From != c.id {
		return
	}

	c.mu.Lock()
	if !c.reading {
		c.mu.Unlock()
		return
	}
	if _, ok := c.gatherSet[msg.Sender]; ok {
		c.mu.Unlock()
		return
	}
	//更新senders集合
	c.gatherSet[msg.Sender] = struct{}{}
	// 根据来自sender的信息更新收集到的seq们
	for i := 0; i < len(msg.Seqs) && i < len(msg.Datas); i++ {
		seq := msg.Seqs[i]
		if _, exists := c.gatheredValues[seq]; !exists {
			c.gatheredValues[seq] = msg.Datas[i]
		}
		if int64(seq) > c.recoverMaxSeq {
			c.recoverMaxSeq = int64(seq)
		}
	}

	quorum := len(c.broadcastPeers)
	got := len(c.gatherSet)
	maxSeq := c.recoverMaxSeq
	//拷贝一份gathered的values
	values := make(map[uint64][]byte, len(c.gatheredValues))
	for k, v := range c.gatheredValues {
		values[k] = v
	}
	c.mu.Unlock()

	if got < quorum {
		return
	}
	//这里相当于大家都没有decide任何一个seq，直接返回
	if maxSeq < 0 {
		c.finishRecoveryIfComplete()
		return
	}

	for s := uint64(0); s <= uint64(maxSeq); s++ {
		c.mu.Lock()
		_, alreadyDecided := c.decided[s]
		c.mu.Unlock()
		if alreadyDecided {
			continue
		}
		//如果gather到的values中间有空洞（不是连续的），那就跳过这个
		v, ok := values[s]
		if !ok {
			continue
		}
		//存在这样的值，gather收集到，但leader没有decide的，leader就impose它（因为一定不能再propose一个新值，收到就代表已经有节点decide这个值了）
		c.imposeAsLeader(s, v)
	}

	c.finishRecoveryIfComplete() //传一个读完毕的信号
}

func (c *Consensus) handleImpose(msg *myrpc.ConsensusMsg) {
	c.mu.Lock()
	if inst, ok := c.decided[msg.Seq]; ok {
		c.mu.Unlock()
		ack := &myrpc.ConsensusMsg{Type: myrpc.ACK, Sender: c.id, From: msg.From, Seq: msg.Seq, Data: inst.Data}
		c.sendMessage(ack, int(msg.From))
		return
	}

	c.accepted[msg.Seq] = msg.Data
	c.mu.Unlock()

	ack := &myrpc.ConsensusMsg{Type: myrpc.ACK, Sender: c.id, From: msg.From, Seq: msg.Seq, Data: msg.Data}
	c.sendMessage(ack, int(msg.From))
}

func (c *Consensus) handleAck(msg *myrpc.ConsensusMsg) {
	if c.id != c.leader || msg.From != c.id {
		return
	}

	c.mu.Lock()
	if _, ok := c.decided[msg.Seq]; ok {
		c.mu.Unlock()
		return
	}
	if _, ok := c.ackSet[msg.Seq]; !ok {
		c.ackSet[msg.Seq] = make(map[uint8]struct{})
	}
	c.ackSet[msg.Seq][msg.Sender] = struct{}{}

	quorum := len(c.broadcastPeers)
	ackCnt := len(c.ackSet[msg.Seq])

	v, ok := c.proposeData[msg.Seq]
	if !ok {
		v = msg.Data
		c.proposeData[msg.Seq] = v
	}
	c.mu.Unlock()

	if ackCnt >= quorum {
		//c.instanceLog.logger.DPrintf("I have decided %v", msg.Seq)
		d := &myrpc.ConsensusMsg{Type: myrpc.DECIDE, Sender: c.id, From: c.id, Seq: msg.Seq, Data: v}
		c.broadcastMessage(d)
	}
}

func (c *Consensus) handleDecide(msg *myrpc.ConsensusMsg) {
	if _, ok := c.decided[msg.Seq]; ok {
		return
	}
	if c.id == c.leader {
		c.proposeChan <- struct{}{}
	}
	instance := &Instance{
		Seq:  msg.Seq,
		Data: msg.Data,
	}
	c.decided[msg.Seq] = instance
	if msg.Seq > c.max_decided {
		c.max_decided = msg.Seq
	}
	if msg.Seq == 0 || (msg.Seq >= 1 && c.instances[msg.Seq-1] != nil) {
		c.instances[msg.Seq] = instance
		//c.instanceLog.logger.DPrintf("my current seq is %v", c.seq)
		//c.instanceLog.logger.DPrintf("my max seq is %v", c.recoverMaxSeq)
		c.instanceLog.commitInstance(instance)
		for subSeq := msg.Seq + 1; c.instanceBuffer[subSeq] != nil; subSeq++ {
			c.instances[subSeq] = c.instanceBuffer[subSeq]
			c.instanceLog.commitInstance(c.instanceBuffer[subSeq])
			delete(c.instanceBuffer, subSeq)
		}
	} else {
		c.instanceBuffer[msg.Seq] = instance
	}

}

func (c *Consensus) imposeAsLeader(seq uint64, data []byte) {
	c.mu.Lock()
	if c.id != c.leader {
		c.mu.Unlock()
		return
	}
	c.proposeData[seq] = data
	c.ackSet[seq] = make(map[uint8]struct{})
	c.mu.Unlock()

	im := &myrpc.ConsensusMsg{Type: myrpc.IMPOSE, Sender: c.id, From: c.id, Seq: seq, Data: data}
	c.broadcastMessage(im)
}

func (c *Consensus) finishRecoveryIfComplete() { //一个工具函数，用于在不同情况下发送读取完毕的信号
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.id != c.leader || !c.reading {
		//c.instanceLog.logger.DPrintf("由于不是leader，工具函数返回了")
		return
	}

	if c.recoverMaxSeq < 0 {
		c.reading = false
		c.recoverAnnounced = true
		//c.seq = c.nextSeqLocked()
		c.seq = 0
		select {
		case c.readEndChan <- struct{}{}:
		default:
		}
		//c.instanceLog.logger.DPrintf("由于maxseq<0，工具函数返回了")
		return
	}
	/*
		for s := uint64(0); s <= uint64(c.recoverMaxSeq); s++ {
			if _, ok := c.decided[s]; !ok {
				c.instanceLog.logger.DPrintf("由于decided有空洞，工具函数返回了")
				return
			}
		}
	*/
	c.reading = false
	c.seq = uint64(c.recoverMaxSeq) + 1
	if !c.recoverAnnounced {
		c.recoverAnnounced = true
		select {
		case c.readEndChan <- struct{}{}:
		default:
		}
	}
}

/*
	func (c *Consensus) nextSeqLocked() uint64 {
		var max uint64
		var has bool
		for s := range c.decided {
			if !has || s > max {
				max = s
				has = true
			}
		}
		if !has {
			return 0
		}
		return max + 1
	}
*/
func (c *Consensus) proposeLoop() { //这个循环用来提出“新的”seq&value，旧的seq的value要么已经decided，要么impose时沿用其他节点已经decided的那个值
	//先恢复历史
	select {
	case <-c.readEndChan:
	default:
		//c.instanceLog.logger.DPrintf("leader is reading others!seq:%v,maxseq:%v", c.seq, c.recoverMaxSeq)
		c.mu.Lock()
		c.reading = true
		c.recoverAnnounced = false
		c.gatherSet = make(map[uint8]struct{})
		c.gatheredValues = make(map[uint64][]byte)
		c.recoverMaxSeq = -1
		c.mu.Unlock()

		read := &myrpc.ConsensusMsg{Type: myrpc.READ, Sender: c.id, From: c.id}
		c.broadcastMessage(read)
		<-c.readEndChan
	}

	cnt := 0
	for {
		select {
		case <-c.proposeChan: //这个proposechan保证了一定是上一个seq决定后才能提下一个新的seq
			if cnt < int(c.interval) { //

				c.mu.Lock()
				seq := c.seq
				max_decided := c.max_decided
				c.mu.Unlock()
				if seq != max_decided+1 && max_decided != 0 { //严格约束propose的进度，leader必须等到上一个seq决定的消息
					continue
				}
				instance := c.instanceLog.getInstance(seq)
				msg := &myrpc.ConsensusMsg{
					Type:   myrpc.IMPOSE,
					Sender: c.id,
					From:   c.id,
					Seq:    instance.Seq,
					Data:   instance.Data,
				}

				c.mu.Lock()
				c.proposeData[instance.Seq] = instance.Data
				c.ackSet[instance.Seq] = make(map[uint8]struct{}) //注意这里的ackset是一个两层的，第一层是seq，内容对应的是每个seq收到的ack集合
				c.seq++
				c.mu.Unlock()

				c.broadcastMessage(msg)
				cnt++
			}
		case <-c.timeoutChan:
			c.newLeaderChan <- struct{}{}
			return
		}
	}
}

func (c *Consensus) timer(t int) {
	cnt := 0
	for {
		time.Sleep(time.Duration(t) * time.Second)
		if c.id == c.leader {
			c.timeoutChan <- struct{}{}
		} else {
			c.newLeaderChan <- struct{}{}
		}
		cnt += t
		if cnt >= c.testTime {
			c.endChan <- struct{}{}
			return
		}
	}
}

func (c *Consensus) Run() {
	time.Sleep(1 * time.Second)

	for id := range c.peers {
		c.peers[id].Connect()
	}

	if c.id == c.leader {
		c.leaderChan <- struct{}{}
		c.readEndChan <- struct{}{}
		c.proposeChan <- struct{}{}
	}

	go c.timer(c.timeout)

	for {
		select {
		case <-c.leaderChan:
			//c.instanceLog.logger.DPrintf("%v is now leader!", c.id)
			go c.proposeLoop()
		case msg := <-c.msgChan:
			c.handleMsg(msg)
		case <-c.endChan:
			c.nodeEndChan <- struct{}{}
			return
		case <-c.newLeaderChan:
			c.leader = (c.leader + 1) % c.n
			if c.id == c.leader {
				c.leaderChan <- struct{}{}
				c.proposeChan <- struct{}{}
			}
		}
	}
}
