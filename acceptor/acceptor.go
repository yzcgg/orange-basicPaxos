package acceptor

import (
	"fmt"
	"log"
	"net"
	"net/rpc"
	"orange-paxos/message"
)

type Acceptor struct {
	lis net.Listener
	id int
	minProposal int
	acceptedNumber int
	acceptedValue interface{}

	learners []int
}

func (a *Acceptor) Prepare(args *message.MsgArgs, reply *message.MsgReply) error {
	if args.Number >= a.minProposal {
		a.minProposal = args.Number
		reply.Number = a.acceptedNumber
		reply.Value = a.acceptedValue
		reply.Ok = true
	} else {
		reply.Ok = false
	}
	return nil
}

func (a *Acceptor) Accept(args *message.MsgArgs, reply *message.MsgReply) error {
	if args.Number >= a.minProposal {
		a.minProposal = args.Number
		a.acceptedNumber = args.Number
		a.acceptedValue = args.Value
		reply.Ok = true
		for _, lid := range a.learners {
			go func(learner int) {
				args.From = a.id
				args.To = learner
				resp := &message.MsgReply{}
				addr := fmt.Sprintf("127.0.0.1:%d", learner)
				ok := message.Call(addr, "Learner.Learn", args, resp)
				if !ok {
					return
				}
			}(lid)
		}
	} else {
		reply.Ok = false
	}
	return nil
}

func NewAcceptor(id int, learners []int) *Acceptor {
	acceptor := &Acceptor{
		id: id,
		learners: learners,
	}
	acceptor.server()
	return acceptor
}

func (a *Acceptor) server() {
	rpcs := rpc.NewServer()
	rpcs.Register(a)
	addr := fmt.Sprintf(":%d", a.id)
	l, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatal("listen error: ", err)
	}
	a.lis = l
	go func() {
		for {
			conn, err := a.lis.Accept()
			if err != nil {
				continue
			}
			go rpcs.ServeConn(conn)
		}
	}()
}

func (a *Acceptor) Close() {
	a.lis.Close()
}