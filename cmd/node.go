package main

import (
	"flag"
	"fmt"

	"nis3355/core"
)

func main() {
	//default: 5 nodes
	id := flag.Int("i", 0, "[node id]")
	timeout := flag.Int("o", 10, "[leader change timeout (sec)]")
	leaderInterval := flag.Int("l", 100, "[leader change interval (seq num)]")
	testTime := flag.Int("t", 50, "[test time (sec)]")
	flag.Parse()

	nodeEndChan := make(chan struct{}, 1)
	config := core.GetConfig(*id)
	c := core.InitConsensus(config, *timeout, *leaderInterval, *testTime, nodeEndChan)
	go c.Run()

	<-nodeEndChan
	fmt.Printf("Node %v finished test\n", *id)
}
