// pkg/node/node.go
package node

import (
	"fmt"
	"mynode/pkg/algorithm/crypto_tool"
	"mynode/pkg/common"
	"mynode/pkg/logger"
	"mynode/pkg/transmission"
	"sync"
)

type Node struct {
	Send_ch    chan common.Message
	Receive_ch chan common.Message

	Log_ch chan logger.Log

	port      string
	NumNodes  int
	NumClient int
	Me        string
	Key_list  crypto_tool.Key_list

	State         *ConsensusState
	Message_log   *Message_log
	Execution_log execution_log
}

type ConsensusState struct {
	Phase Phase
	Role  Role
	View  uint64

	LeaderNode string

	Request_msg      common.Message
	Client_timestamp uint64

	PrePrepare_msg        common.Message
	Seqnum                uint64
	Client_message_digest []byte
	PrePare_list          []common.Message
	Commit_list           []common.Message

	Committed       bool
	Committed_local bool

	Last_Seqnum     uint64
	Last_checkpoint uint64
	GC_flg          bool
	Checkpoint_list []common.Message

	ViewChange_list []common.Message

	Reply_list   []common.Message
	Client_clock uint64
}

type Message_log struct {
	Mu         sync.Mutex
	PrePrepare map[uint64]common.Message
	Prepare    map[uint64][]common.Message
	Commit     map[uint64][]common.Message
}

type execution_log map[string]map[uint64]value

type value struct {
	View   uint64
	Seqnum uint64
	Result string
}

type Role uint8

const (
	Leader Role = iota
	Follower
)

type Phase uint8

const (
	WaitRequest Phase = iota
	PhasePrePrepared
	PhasePrepared
	PhaseCommitted
	PhaseReply
)

func (n *Node) Send(msg common.Message) {
	if msg.Header.To == "BC" {
		for i := 1; i <= n.NumNodes; i++ {
			toaddr := fmt.Sprintf("node%d", i)
			if toaddr != n.Me {
				msg_copy := msg
				msg_copy.Header.To = toaddr
				n.Send_ch <- msg_copy
			}
		}

	} else {
		n.Send_ch <- msg
	}

}

func NewNode(port string, numNodes int, numClient int, me string) (*Node, error) {

	keys, err := crypto_tool.Generate_Pubkey(numNodes, numClient, me)
	if err != nil {
		return nil, fmt.Errorf("generate key filed: %w", err)
	}

	var state ConsensusState

	var message_log = Message_log{
		PrePrepare: make(map[uint64]common.Message),
		Prepare:    make(map[uint64][]common.Message),
		Commit:     make(map[uint64][]common.Message),
	}

	var execution_log execution_log = map[string]map[uint64]value{}

	n := &Node{
		Send_ch:    make(chan common.Message),
		Receive_ch: make(chan common.Message, common.Max_buffer),
		Log_ch:     make(chan logger.Log, common.Max_buffer),

		port:          port,
		NumNodes:      numNodes,
		NumClient:     numClient,
		Me:            me,
		Key_list:      keys,
		State:         &state,
		Message_log:   &message_log,
		Execution_log: execution_log,
	}

	n.State.Seqnum = 0
	n.State.View = 0
	if me == "node1" {
		n.State.Role = Leader
	} else {
		n.State.Role = Follower
	}

	n.State.LeaderNode = "node1"
	n.State.GC_flg = false
	n.State.Last_checkpoint = 0
	n.State.Checkpoint_list = []common.Message{}

	go logger.Logger(n.Log_ch, "/var/log/"+me+".log", logger.Performance)

	go transmission.Transmission_control(n.Send_ch, n.Receive_ch, n.Log_ch, n.port)

	return n, nil
}

func (n *Node) Receive() common.Message {
	return <-n.Receive_ch
}

func (ml *Message_log) NeedGC(n *Node, k int) bool {
	k = k / 2
	if !n.State.GC_flg && len(ml.Commit) >= k {
		return true
	} else {
		return false
	}
}

func (ml *Message_log) SetLog(n *Node, Cmd common.CommandType) error {
	ml.Mu.Lock()
	defer ml.Mu.Unlock()

	switch Cmd {
	case common.CmdPrePrepare:
		value, ok := ml.PrePrepare[n.State.Seqnum]

		if ok {
			return fmt.Errorf("Exist log: seqnum = %d value = %v", n.State.Seqnum, value)
		}

		ml.PrePrepare[n.State.Seqnum] = n.State.PrePrepare_msg

	case common.CmdPrepare:
		value, ok := ml.Prepare[n.State.Seqnum]

		if ok {
			return fmt.Errorf("Exist log: seqnum = %d value = %v", n.State.Seqnum, value)
		}

		ml.Prepare[n.State.Seqnum] = n.State.PrePare_list

	case common.CmdCommit:
		value, ok := ml.Commit[n.State.Seqnum]

		if ok {
			return fmt.Errorf("Exist log: seqnum = %d value = %v", n.State.Seqnum, value)
		}

		ml.Commit[n.State.Seqnum] = n.State.Commit_list
	default:
		return fmt.Errorf("Bad command")

	}

	return nil
}

func (ml *Message_log) GC(max uint64) error {
	ml.Mu.Lock()
	defer ml.Mu.Unlock()

	for k := range ml.PrePrepare {
		if k <= max {
			delete(ml.PrePrepare, k)
			delete(ml.Prepare, k)
			delete(ml.Commit, k)
		}
	}
	return nil
}

func (elog execution_log) Add(client string, ts uint64, reply common.Reply) error {
	var log_value value
	log_value.View = reply.View
	log_value.Seqnum = reply.Seqnum
	log_value.Result = reply.Result

	if _, ok := elog[client]; !ok {
		elog[client] = make(map[uint64]value)
	}

	if _, exists := elog[client][ts]; exists {
		return fmt.Errorf("duplicate timestamp %d for client %s", ts, client)
	}

	elog[client][ts] = log_value
	return nil
}
