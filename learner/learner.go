package learner

import (
	"fmt"
	"log"
	"net"
	"net/rpc"

	"orange-paxos/message"
)

type Learner struct {
	lis         net.Listener
	id          int
	acceptedMsg map[int]message.MsgArgs
}

func NewLearner(id int, acceptorIds []int) *Learner {
	learner := &Learner{
		id:          id,
		acceptedMsg: make(map[int]message.MsgArgs),
	}
	for _, aid := range acceptorIds {
		learner.acceptedMsg[aid] = message.MsgArgs{
			Number: 0,
			Value:  nil,
		}
	}
	learner.server(id)
	return learner
}

func (l *Learner) server(id int) {
	rpcs := rpc.NewServer()
	rpcs.Register(l)
	addr := fmt.Sprintf(":%d", id)
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatal("listen error: ", err)
	}
	l.lis = lis
	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				continue
			}
			go rpcs.ServeConn(conn)
		}
	}()
}

func (l *Learner) Close() {
	l.lis.Close()
}

func (l *Learner) majority() int {
	return len(l.acceptedMsg)/2 + 1
}

func (l *Learner) Learn(args *message.MsgArgs, reply *message.MsgReply) error {
	oldMsg := l.acceptedMsg[args.From]
	if args.Number > oldMsg.Number {
		l.acceptedMsg[args.From] = *args
		reply.Ok = true
	} else {
		reply.Ok = false
	}
	return nil
}

func (l *Learner) Chosen() interface{} {
	acceptCounts := make(map[int]int)
	acceptMsgs := make(map[int]message.MsgArgs)
	for _, msg := range l.acceptedMsg {
		if msg.Number != 0 {
			acceptCounts[msg.Number]++
			acceptMsgs[msg.Number] = msg
		}
	}

	fmt.Printf("learner %d acceptCounts %+v\n", l.id, acceptCounts)

	for acceptedMsgNumber, count := range acceptCounts {
		if count >= l.majority() {
			return acceptMsgs[acceptedMsgNumber].Value
		}
	}
	return nil
}
