package core

import (
	"log"
	"math/rand"
	"net"
	"net/http"
	"net/rpc"
	"strconv"
	"time"

	"nis3355/mylogger"
	"nis3355/myrpc"
)

type Consensus struct {
	id     uint8
	n      uint8
	f      uint8
	leader uint8
	port   uint64
	seq    uint64
	//InstanceLog
	instanceLog *InstanceLog
	//logger
	logger *mylogger.MyLogger
	//rpc network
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

	// add other local variables you need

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

		// initialize your local variables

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
	// Handle each READ message and send GATHER message to respond.

}

func (c *Consensus) handleGather(msg *myrpc.ConsensusMsg) {
	// Handle each GATHER message to learn previous estimated values.
	// After learning each value, impose it.

	// When finish gathering all the previous instances, give proposeLoop() a signal to impose its own instances
	// c.readEndChan <- struct{}{}
}

func (c *Consensus) handleImpose(msg *myrpc.ConsensusMsg) {
	// Handle each IMPOSE message and send ACK message to respond.

}

func (c *Consensus) handleAck(msg *myrpc.ConsensusMsg) {
	// Handle each ACK message and broadcast decide message.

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
	if msg.Seq == 0 || (msg.Seq >= 1 && c.instances[msg.Seq-1] != nil) {
		c.instances[msg.Seq] = instance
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

func (c *Consensus) proposeLoop() {
	// if new leader, read all previous instances and impose them.
	// ----- start your code here -----

	// ----- end your code here -----
	<-c.readEndChan

	cnt := 0
	for {
		select {
		case <-c.proposeChan:
			if cnt < int(c.interval) {
				instance := c.instanceLog.getInstance(c.seq)
				msg := &myrpc.ConsensusMsg{
					// TODO: add the message type
					From: c.id,
					Seq:  instance.Seq,
					Data: instance.Data,
				}
				c.broadcastMessage(msg)
				c.seq++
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
	// wait for other node to start
	time.Sleep(time.Duration(1) * time.Second)
	//init rpc client
	for id := range c.peers {
		c.peers[id].Connect()
	}

	if c.id == c.leader {
		c.leaderChan <- struct{}{}
		c.readEndChan <- struct{}{}
		c.proposeChan <- struct{}{}
	}
	go c.timer(c.timeout) // time interval (sec) to change leader
	for {
		select {
		case <-c.leaderChan:
			go c.proposeLoop()
		case msg := <-c.msgChan:
			//handle received message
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
