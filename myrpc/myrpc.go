package myrpc

import (
	"fmt"
	"net/rpc"
	"strconv"
	"sync"
	"time"
)

type ClientEnd struct {
	Port uint64

	mu        sync.Mutex
	rpcClient *rpc.Client
}

func (e *ClientEnd) dialLocked() bool {
	// caller holds e.mu
	c, err := rpc.DialHTTP("tcp", "127.0.0.1:"+strconv.Itoa(int(e.Port)))
	if err != nil {
		return false
	}
	e.rpcClient = c
	return true
}

func (e *ClientEnd) Connect() {
	e.mu.Lock()
	defer e.mu.Unlock()
	_ = e.dialLocked() // best-effort; may fail due to startup race
}

func (e *ClientEnd) Call(svcMeth string, args interface{}, reply interface{}) bool {
	// Key fix:
	// 1) If not connected yet, try dialing on demand.
	// 2) If call fails, drop client and retry dialing once.
	e.mu.Lock()
	if e.rpcClient == nil {
		_ = e.dialLocked()
	}
	c := e.rpcClient
	e.mu.Unlock()

	if c != nil {
		if err := c.Call(svcMeth, args, reply); err == nil {
			return true
		} else {
			// retry path
			fmt.Println(err)
		}
	}

	// retry once after a tiny delay (handles startup ordering)
	time.Sleep(30 * time.Millisecond)

	e.mu.Lock()
	// drop any bad client
	if e.rpcClient != nil {
		_ = e.rpcClient.Close()
		e.rpcClient = nil
	}
	ok := e.dialLocked()
	c = e.rpcClient
	e.mu.Unlock()

	if !ok || c == nil {
		return false
	}
	if err := c.Call(svcMeth, args, reply); err == nil {
		return true
	}
	return false
}
