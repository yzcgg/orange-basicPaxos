package proposer

import (
	"fmt"
	"orange-paxos/message"
)

type Proposer struct {
	Id int 
	Round int
	PNumber int
	Acceptors []int
}

func (p *Proposer) majority() int {
	return len(p.Acceptors) / 2 + 1
}

func (p *Proposer) proposalNumber() int {
	return p.Round << 16 | p.Id
}

func (p *Proposer) Propose(v interface{}) interface{} {
	p.Round++
	p.PNumber = p.proposalNumber()

	// phase 1
	prepareCount := 0
	maxNumber := 0
	for _, aid := range p.Acceptors {
		args := message.MsgArgs {
			Number: p.PNumber,
			From: p.Id,
			To: aid,
		}
		reply := &message.MsgReply{}
		addr := fmt.Sprintf("127.0.0.1:%d", aid)
		ok := message.Call(addr, "Acceptor.Prepare", args, reply)
		if !ok {
			continue
		}

		if reply.Ok {
			prepareCount++
			if reply.Number > maxNumber {
				maxNumber = reply.Number
				v = reply.Value
			}
		}

		if prepareCount == p.majority() {
			break
		}
	}

	// phase 2
	acceptCount := 0
	if prepareCount >= p.majority() {
		for _, aid := range p.Acceptors {
			args := message.MsgArgs {
				Number: p.PNumber,
				From: p.Id,
				To: aid,
				Value: v,
			}
			reply := &message.MsgReply{}
			addr := fmt.Sprintf("127.0.0.1:%d", aid)
			ok := message.Call(addr, "Acceptor.Accept", args, reply)
			if !ok {
				continue
			}

			if reply.Ok {
				acceptCount++
			}
		}

		if acceptCount >= p.majority() {
			return v
		}
	}
	return nil
}