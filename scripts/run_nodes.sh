#!/bin/bash
go build -o ../cmd/node ../cmd/node.go

tmux new -d -s node0 "../cmd/node -i 0 -o $1 -l $2 -t $3"
tmux new -d -s node1 "../cmd/node -i 1 -o $1 -l $2 -t $3"
tmux new -d -s node2 "../cmd/node -i 2 -o $1 -l $2 -t $3"
tmux new -d -s node3 "../cmd/node -i 3 -o $1 -l $2 -t $3"
tmux new -d -s node4 "../cmd/node -i 4 -o $1 -l $2 -t $3"
