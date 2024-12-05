package core

import (
	"math/rand"
	"nis3355/mylogger"
	"sync"
	"time"
)

type Instance struct {
	Seq  uint64
	Data []byte
}

type InstanceLog struct {
	Id           uint8
	DataSize     uint64
	InstancesMap map[string]*Instance
	KeysMap      map[*Instance]string
	logger       *mylogger.MyLogger
	mu           sync.Mutex
}

func InitInstanceLog(id uint8, datasize uint64) *InstanceLog {
	instancesMap := make(map[string]*Instance)
	keysMap := make(map[*Instance]string)
	instanceLog := &InstanceLog{
		Id:           id,
		DataSize:     datasize,
		InstancesMap: instancesMap,
		KeysMap:      keysMap,
		logger:       mylogger.InitLogger("instancelog", id),
		mu:           sync.Mutex{},
	}
	return instanceLog
}

func Instance2Hash(instance *Instance) []byte {
	hash, _ := ComputeHash(instance.Data)
	return hash
}

func Hash2Key(hash []byte) string {
	var key []byte
	for i := 0; i < 20; i++ {
		key = append(key, uint8(97)+uint8(hash[i]%(26)))
	}
	return string(key)
}
func Instance2Key(instance *Instance) string {
	return Hash2Key(Instance2Hash(instance))
}

func (il *InstanceLog) AddInstanceToLog(instance *Instance) {
	il.mu.Lock()
	defer il.mu.Unlock()
	il.KeysMap[instance] = Instance2Key(instance)
	il.InstancesMap[Instance2Key(instance)] = instance
}

func (il *InstanceLog) getInstance(seq uint64) *Instance {
	data := make([]byte, il.DataSize)
	for i := uint64(0); i < il.DataSize; i++ {
		data[i] = byte(rand.Intn(256))
	}
	instance := &Instance{
		Seq:  seq,
		Data: data,
	}
	il.logger.DPrintf("generate Instance[%v] in seq %v at %v", Instance2Key(instance), instance.Seq, time.Now().UnixNano())
	return instance
}

func (il *InstanceLog) commitInstance(instance *Instance) {
	il.AddInstanceToLog(instance)
	il.logger.DPrintf("commit Instance[%v] in seq %v at %v", Instance2Key(instance), instance.Seq, time.Now().UnixNano())
}
