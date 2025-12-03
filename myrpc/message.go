package myrpc

// MessageType example
type MessageType uint8

const (
	READ MessageType = iota
	GATHER
	IMPOSE
	ACK
	DECIDE
)

// func (mt MessageType) String() string {
// 	switch mt {
// 	case PREPREPARE:
// 		return "PREPREPARE"
// 	case PREPARE:
// 		return "PREPARE"
// 	case COMMIT:
// 		return "COMMIT"
// 	}
// 	return "UNKNOW MESSAGETYPE"
// }

type ConsensusMsg struct {
	Type   MessageType
	Sender uint8 // identify the sender of the message
	From   uint8 // identify the proposer of the instance
	Seq    uint64
	Data   []byte

	// add other message content you need
	// for example, to GATHER all previous instances, we need:
	// Seqs  []uint64
	// Datas [][]byte
}

type ConsensusMsgReply struct {
}
