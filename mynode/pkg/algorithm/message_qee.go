package algorithm

import (
	"log"
	"mynode/pkg/common"
	"mynode/pkg/node"
)

var buffer int = 500

// メッセージのキューイング
var request_qee = make(chan common.Message, buffer)
var preprepare_qee = make(chan common.Message, buffer)
var prepare_qee = make(chan common.Message, buffer)
var commit_qee = make(chan common.Message, buffer)
var CheckPoint_qee = make(chan common.Message, buffer)
var NewView_qee = make(chan common.Message, buffer)
var ViewChange_qee = make(chan common.Message, buffer)

func queuing_message(n *node.Node) {
	for {
		msg := n.Receive()

		// 共通検証（署名など）
		if err := ValidateCommon(n, msg); err != nil {
			log.Printf("[Queue] DROP invalid common: %v", err)
			continue
		}

		switch msg.Header.Command {

		case common.CmdRequest:
			if _, ok := msg.Body.(*common.Request); !ok {
				log.Printf("[Queue] DROP CmdRequest body=%T", msg.Body)
				continue
			}
			request_qee <- msg

		case common.CmdPrePrepare:
			if _, ok := msg.Body.(*common.PrePrepare); !ok {
				log.Printf("[Queue] DROP CmdPrePrepare body=%T", msg.Body)
				continue
			}
			preprepare_qee <- msg

		case common.CmdPrepare:
			if _, ok := msg.Body.(*common.Prepare); !ok {
				log.Printf("[Queue] DROP CmdPrepare body=%T", msg.Body)
				continue
			}
			prepare_qee <- msg

		case common.CmdCommit:
			if _, ok := msg.Body.(*common.Commit); !ok {
				log.Printf("[Queue] DROP CmdCommit body=%T", msg.Body)
				continue
			}
			commit_qee <- msg

		case common.CmdCheckPoint:
			if _, ok := msg.Body.(*common.CheckPoint); !ok {
				log.Printf("[Queue] DROP CmdCheckPoint body=%T", msg.Body)
				continue
			}
			CheckPoint_qee <- msg

		case common.CmdViewChange:
			if _, ok := msg.Body.(*common.ViewChange); !ok {
				log.Printf("[Queue] DROP CmdViewChange body=%T", msg.Body)
				continue
			}
			ViewChange_qee <- msg

		case common.CmdNewView:
			if _, ok := msg.Body.(*common.NewView); !ok {
				log.Printf("[Queue] DROP CmdNewView body=%T", msg.Body)
				continue
			}
			NewView_qee <- msg

		default:
			log.Printf(
				"[Queue] DROP unknown command=%v body=%T",
				msg.Header.Command,
				msg.Body,
			)
			continue
		}
	}
}

func drainMessageChannel(ch <-chan common.Message) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}

func drainAllchannel() {
	drainMessageChannel(preprepare_qee)
	drainMessageChannel(prepare_qee)
	drainMessageChannel(commit_qee)
}
