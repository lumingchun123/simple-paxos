package myrpc

type MessageType uint8

const (
	READ MessageType = iota
	GATHER
	IMPOSE
	ACK
	DECIDE
)

type ConsensusMsg struct {
	Type   MessageType
	Sender uint8 // real sender of this RPC
	From   uint8 // leader id (proposer) for this instance round
	Seq    uint64
	Data   []byte

	// for GATHER: batch reply of known decided instances
	Seqs  []uint64
	Datas [][]byte
}

type ConsensusMsgReply struct{}
