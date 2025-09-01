package paxos_test

import (
	"testing"

	"orange-paxos/acceptor"
	"orange-paxos/learner"
	"orange-paxos/proposer"
)

func TestSingleProposer(t *testing.T) {
	acceptorIds := []int{1000, 1001, 1002}
	learnerIds := []int{2001}
	acceptors, learners := start(acceptorIds, learnerIds)
	defer cleanup(acceptors, learners)

	p := &proposer.Proposer{
		Id:        1,
		Acceptors: acceptorIds,
	}

	value := p.Propose("come on yzc!")
	if value != "come on yzc!" {
		t.Errorf("value %v != %v", value, "come on yzc!")
	}

	learnValue := learners[0].Chosen()
	if learnValue != value {
		t.Errorf("learnValue %v != %v", learnValue, value)
	}
}

func TestDoubleProposer(t *testing.T) {
	acceptorIds := []int{1000, 1001, 1002}
	learnerIds := []int{2001}
	acceptors, learners := start(acceptorIds, learnerIds)
	defer cleanup(acceptors, learners)

	for i := 0; i < 100; i++ {
		p1 := &proposer.Proposer{
			Id:        1,
			Acceptors: acceptorIds,
		}
		value1 := p1.Propose("come on yzc!!!")

		p2 := &proposer.Proposer{
			Id:        1,
			Acceptors: acceptorIds,
		}
		value2 := p2.Propose("yzc NB!")

		// t.Logf("value1: %v", value1)
		// t.Logf("value2: %v", value2)
		if value1 != value2 {
			t.Errorf("value1 %v != %v", value1, value2)
		}

		learnValue := learners[0].Chosen()
		t.Logf("learnValue: %v", learnValue)
		if learnValue != value1 {
			t.Errorf("learnValue %v != %v", learnValue, value1)
		}
	}
}

func start(acceptorIds []int, learnerIds []int) ([]*acceptor.Acceptor, []*learner.Learner) {
	acceptors := make([]*acceptor.Acceptor, 0)
	for _, aid := range acceptorIds {
		acceptors = append(acceptors, acceptor.NewAcceptor(aid, learnerIds))
	}

	learners := make([]*learner.Learner, 0)
	for _, lid := range learnerIds {
		learners = append(learners, learner.NewLearner(lid, acceptorIds))
	}
	return acceptors, learners
}

func cleanup(acceptors []*acceptor.Acceptor, learners []*learner.Learner) {
	for _, a := range acceptors {
		a.Close()
	}
	for _, l := range learners {
		l.Close()
	}
}
