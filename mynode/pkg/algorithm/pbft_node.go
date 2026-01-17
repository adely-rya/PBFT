package algorithm

import (
	"fmt"
	"log"
	"mynode/pkg/algorithm/crypto_tool"
	"mynode/pkg/common"
	"mynode/pkg/logger"
	"mynode/pkg/node"
	"slices"
	"time"
)

func Pbft_node(n *node.Node) {

	f := int((n.NumNodes - 1) / 3)
	threshold_high = 2*f + 1
	threshold_low = f + 1
	NodeTimeUp = 2

	k = 300

	go queuing_message(n)
	Onum := 0

	for {
		log.Printf("[PBFT-NODE]view = %d  leader is %s \n", n.State.View, n.State.LeaderNode)

		if n.State.Role == node.Leader {
			leader(n, Onum)
		} else {
			follower(n)
		}

		err := viewchange(n)

		if err != nil {
			log.Panicln("view change error: %w", err)
		}

		err, Onum = newview(n)
		if err != nil {
			log.Panicln("New view error: %w", err)
		}

	}

}

func leader(n *node.Node, onum int) {

	for {

		init_state(n)

		if onum == 0 {
			err := request(n)
			if err == ErrTimeOut {
				return
			} else if err != nil {
				log.Println("[LeadearNode]Request error:%w", err)
				continue
			}
		}

		err := pre_prepare(n, "l")
		if err != nil {
			log.Panicln("[LeadearNode]Preprepare error:%w", err)
		}

		err = prepare(n, "l")
		if err != nil {
			log.Panicln("[LeadearNode]Prepare error:%w", err)
		}

		err = commit(n)
		if err != nil {
			log.Panicln("[LeadearNode]Commit error:%w", err)
		}

		if n.State.Committed_local && !noop(n.State.Client_message_digest) {
			err = nil //実行
		}

		err = reply(n)
		if err != nil {
			log.Panicln("[LeadearNode]Reply error:%w", err)
		}

		if n.Message_log.NeedGC(n, k) {
			n.State.GC_flg = true
			checkpoint(n, n.State.Last_Seqnum)
		}

		if onum != 0 {
			onum--
		}

	}
}

func follower(n *node.Node) {

	for {
		init_state(n)

		err := pre_prepare(n, "f")
		if err == ErrTimeOut {
			return
		} else if err != nil {
			log.Println("[FollowerNode]Preprepare error:%w", err)
		}

		err = prepare(n, "f")
		if err != nil {
			log.Panicln("[FollowerNode]Prepare error:%w", err)
		}

		err = commit(n)
		if err != nil {
			log.Panicln("[FollowerNode]Commit error:%w", err)
		}

		if n.State.Committed_local {
			err = nil //実行
		}

		err = reply(n)
		if err != nil {
			log.Panicln("[FollowerNode]Reply error:%w", err)
		}

		if n.Message_log.NeedGC(n, k) {
			n.State.GC_flg = true
			checkpoint(n, n.State.Last_Seqnum)
		}

	}

}

func viewchange(n *node.Node) error {
	logger.STRLogset(n.Log_ch, "viewchange function")
	var msg common.Message
	msg.Header.From = n.Me
	msg.Header.To = "BC"
	msg.Header.Command = common.CmdViewChange

	var viewchangemsg common.ViewChange
	viewchangemsg.NewView = n.State.View + 1
	viewchangemsg.StableCheckPoint = n.State.Last_checkpoint

	if len(n.State.Checkpoint_list) > 0 {
		viewchangemsg.CheckPointCertificate = make(
			[]common.Message,
			len(n.State.Checkpoint_list),
		)
		copy(viewchangemsg.CheckPointCertificate, n.State.Checkpoint_list)
	}

	viewchangemsg.PreParelist = n.Message_log.Prepare
	viewchangemsg.PrePreparelist = n.Message_log.PrePrepare

	msg.Body = &viewchangemsg

	digest, err := crypto_tool.MakeDigest(msg.Body)
	if err != nil {
		return fmt.Errorf("Make Prepare message Digest Error:%w", err)
	}

	sig, err := crypto_tool.SignDigest(digest, n.Key_list, crypto_tool.Ed)
	if err != nil {
		return fmt.Errorf("Sign Prepare message Digest Error:%w", err)
	}

	msg.Header.Signature = sig
	n.Send(msg)
	logger.STRLogset(n.Log_ch, "send viewchange")

	n.State.ViewChange_list = append(n.State.ViewChange_list, msg)

	return nil
}

func newview(n *node.Node) (error, int) {
	logger.STRLogset(n.Log_ch, "newview function")

	n.State.View += 1
	leadernum := n.State.View%uint64(n.NumNodes) + 1
	n.State.LeaderNode = fmt.Sprintf("node%d", leadernum)

	if n.State.LeaderNode == n.Me {
		n.State.Role = node.Leader
		log.Println("leader is me~!")
		n.State.ViewChange_list = []common.Message{}

		var viewchangemsg common.Message
		for len(n.State.ViewChange_list) != threshold_high {

			viewchangemsg = <-ViewChange_qee
			err := ValidateCommand(n, viewchangemsg)
			if err == nil {
				n.State.ViewChange_list = append(n.State.ViewChange_list, viewchangemsg)
			}
		}
		logger.STRLogset(n.Log_ch, "collect view change message")

		mins := get_latest_checkpoint(n, n.State.ViewChange_list)
		maxs := get_max_seqnum(n.State.ViewChange_list)
		log.Println(mins, maxs)

		var msg common.Message
		msg.Header.From = n.Me
		msg.Header.To = "BC"
		msg.Header.Command = common.CmdNewView

		var newview common.NewView
		newview.NewView = n.State.View
		newview.Viewchangemsg = n.State.ViewChange_list
		newview.O = make_preprepare(n, mins, maxs)

		msg.Body = &newview

		digest, err := crypto_tool.MakeDigest(msg.Body)
		if err != nil {
			return fmt.Errorf("Make Preprepare message Digest Error:%w", err), 0
		}

		sig, err := crypto_tool.SignDigest(digest, n.Key_list, crypto_tool.Ed)
		if err != nil {
			return fmt.Errorf("Sign Preprepare message Digest Error:%w", err), 0
		}

		msg.Header.Signature = sig

		n.Send(msg)

		drainMessageChannel(preprepare_qee)
		for _, preprepare := range newview.O {
			preprepare_qee <- preprepare
		}
		return nil, len(newview.O)

	} else {
		n.State.Role = node.Follower

		newview := <-NewView_qee

		err := ValidateCommand(n, newview)
		if err != nil {
			return fmt.Errorf("Validate NewView message Error:%w", err), 0
		}
		logger.STRLogset(n.Log_ch, "collect view change message")

		if !verify_O(n, newview) {
			return fmt.Errorf("Validate NewView's O message Error:%w", err), 0
		}

		drainMessageChannel(preprepare_qee)
		for _, preprepare := range newview.Body.(*common.NewView).O {
			preprepare_qee <- preprepare
		}
		return nil, len(newview.Body.(*common.NewView).O)

	}

}

func verify_O(n *node.Node, newview common.Message) bool {
	O := newview.Body.(*common.NewView).O

	mins := get_latest_checkpoint(n, newview.Body.(*common.NewView).Viewchangemsg)
	maxs := get_max_seqnum(newview.Body.(*common.NewView).Viewchangemsg)

	var sameMessageList map[uint64]common.Message = make(map[uint64]common.Message)

	for _, viewchange := range newview.Body.(*common.NewView).Viewchangemsg {
		for _, value := range viewchange.Body.(*common.ViewChange).PrePreparelist {
			if mins <= value.Body.(*common.PrePrepare).Seqnum && value.Body.(*common.PrePrepare).Seqnum <= maxs {
				_, ok := sameMessageList[value.Body.(*common.PrePrepare).Seqnum]
				if !ok {
					sameMessageList[value.Body.(*common.PrePrepare).Seqnum] = value
				}
			}
		}

	}

	seqnum := mins

	for _, message := range O {
		if message.Body.(*common.PrePrepare).Seqnum != seqnum {
			log.Println("Bad Seqnumber:", message.Body.(*common.PrePrepare).Seqnum)
			return false
		}

		samemsg, ok := sameMessageList[seqnum]
		if ok {

		}

		var digest []byte
		var err error

		if ok {
			digest, err = crypto_tool.MakeDigest(samemsg.Body)
		} else {
			digest = []byte("no-op")
		}

		if err != nil {
			log.Printf("Make Request message Digest Error:%v", err)
			return false
		}

		if !slices.Equal(digest, message.Body.(*common.PrePrepare).Client_message_digest) {
			log.Println("digest is not match", message.Body.(*common.PrePrepare))
			return false
		}

		seqnum++

		digest, err = crypto_tool.MakeDigest(message.Body)

		if err != nil {
			log.Printf("Generate digest error :%v \n", message.Body.(*common.PrePrepare))
		}

		if !crypto_tool.Verify_message(message.Header.Signature, digest, n.State.LeaderNode, n.Key_list, crypto_tool.Ed) {
			log.Println("Verify Signature is fail:", message.Body.(*common.PrePrepare))
			return false
		}

	}

	return true
}

func get_latest_checkpoint(n *node.Node, viewChange_list []common.Message) uint64 {
	StabelCheckPoint_list := []uint64{}
	for _, v := range viewChange_list {
		StabelCheckPoint_list = append(StabelCheckPoint_list, v.Body.(*common.ViewChange).StableCheckPoint)
	}

	maxIdx := 0
	maxVal := StabelCheckPoint_list[0]

	for i, v := range StabelCheckPoint_list {
		if v > maxVal {
			maxVal = v
			maxIdx = i
		}
	}

	for _, message := range viewChange_list[maxIdx].Body.(*common.ViewChange).CheckPointCertificate {
		err := ValidateCommand(n, message)
		if err != nil {
			StabelCheckPoint_list[maxIdx] = 0
			break
		}

	}

	return maxVal

}

func get_max_seqnum(viewChange_list []common.Message) uint64 {
	var maxIndex uint64
	first := true

	for _, v := range viewChange_list {
		for index, _ := range v.Body.(*common.ViewChange).PreParelist {
			if first || index > maxIndex {
				maxIndex = index
				first = false
			}

		}

	}

	return maxIndex

}

func make_preprepare(n *node.Node, min uint64, max uint64) []common.Message {
	var prepreparelist []common.Message = []common.Message{}

	var sameMessageList map[uint64]common.Message = make(map[uint64]common.Message)

	for _, viewchange := range n.State.ViewChange_list {
		for _, value := range viewchange.Body.(*common.ViewChange).PrePreparelist {
			if min <= value.Body.(*common.PrePrepare).Seqnum && value.Body.(*common.PrePrepare).Seqnum <= max {
				_, ok := sameMessageList[value.Body.(*common.PrePrepare).Seqnum]
				if !ok {
					sameMessageList[value.Body.(*common.PrePrepare).Seqnum] = value
				}
			}
		}

	}

	for i := min; i <= max; i++ {
		var msg common.Message
		msg.Header.From = n.Me
		msg.Header.Command = common.CmdPrePrepare

		var preprepare common.PrePrepare
		preprepare.NewViewFlg = true
		preprepare.View = n.State.View
		preprepare.Seqnum = i

		samemsg, ok := sameMessageList[i]

		var digest []byte
		var err error

		if ok {
			digest, err = crypto_tool.MakeDigest(samemsg.Body)
		} else {
			digest = []byte("no-op")
		}

		if err != nil {
			log.Printf("Make Request message Digest Error:%v", err)
		}

		preprepare.Client_message_digest = digest

		msg.Body = &preprepare

		digest, err = crypto_tool.MakeDigest(msg.Body)
		if err != nil {
			log.Printf("Make Preprepare message Digest Error:%v", err)
		}

		sig, err := crypto_tool.SignDigest(digest, n.Key_list, crypto_tool.Ed)
		if err != nil {
			log.Printf("Sign Preprepare message Digest Error:%v", err)
		}

		msg.Header.Signature = sig

		prepreparelist = append(prepreparelist, msg)

	}

	return prepreparelist
}

func noop(digest []byte) bool {
	if slices.Equal(digest, []byte("no-op")) {
		return true
	} else {
		return false
	}
}

func request(n *node.Node) error {
	for {
		n.State.Request_msg = <-request_qee
		err := ValidateCommand(n, n.State.Request_msg)

		if err != nil {
			continue
		} else {
			break
		}
	}

	return nil

}

func pre_prepare(n *node.Node, caller string) error {

	n.State.Phase = node.PhasePrePrepared

	if caller == "l" {

		if len(preprepare_qee) > 0 {
			prepreparemsg := <-preprepare_qee
			oldpreprepare, ok := n.Message_log.PrePrepare[prepreparemsg.Body.(*common.PrePrepare).Seqnum]
			if ok {
				n.State.PrePrepare_msg = oldpreprepare
				n.State.Seqnum = oldpreprepare.Body.(*common.PrePrepare).Seqnum
				n.State.Client_timestamp = oldpreprepare.Body.(*common.PrePrepare).Client_message.Timestamp
				n.State.Client_message_digest = oldpreprepare.Body.(*common.PrePrepare).Client_message_digest
			} else {
				n.State.PrePrepare_msg = prepreparemsg
				n.State.Seqnum = prepreparemsg.Body.(*common.PrePrepare).Seqnum
				n.State.Client_message_digest = prepreparemsg.Body.(*common.PrePrepare).Client_message_digest
			}
		} else {

			var msg common.Message

			msg.Header.From = n.Me
			msg.Header.To = "BC"
			msg.Header.Command = common.CmdPrePrepare

			var preprepare common.PrePrepare
			preprepare.View = n.State.View
			n.State.Seqnum++
			preprepare.Seqnum = n.State.Seqnum

			digest, err := crypto_tool.MakeDigest(n.State.Request_msg.Body)
			if err != nil {
				return fmt.Errorf("Make Request message Digest Error:%w", err)
			}

			preprepare.Client_message_digest = digest
			preprepare.Client_message = n.State.Request_msg.Body.(*common.Request)
			preprepare.NewViewFlg = false

			msg.Body = &preprepare

			digest, err = crypto_tool.MakeDigest(msg.Body)
			if err != nil {
				return fmt.Errorf("Make Preprepare message Digest Error:%w", err)
			}

			sig, err := crypto_tool.SignDigest(digest, n.Key_list, crypto_tool.Hmac)
			if err != nil {
				return fmt.Errorf("Sign Preprepare message Digest Error:%w", err)
			}

			msg.Header.Signature = sig

			n.Send(msg)

			n.State.PrePrepare_msg = msg
			n.State.Client_message_digest = digest

		}

	} else if caller == "f" {

		var timer *time.Timer = nil

		var prepreparemsg common.Message
		var requestmsg common.Message

		received := false

		for !received {
			select {
			case prepreparemsg = <-preprepare_qee:
				if prepreparemsg.Body.(*common.PrePrepare).NewViewFlg {
					received = true
					if timer != nil {
						timer.Stop()
					}
				} else {

					if ValidateCommand(n, prepreparemsg) == nil {
						received = true
						if timer != nil {
							timer.Stop()
						}
					}
				}

			case requestmsg = <-request_qee:
				if ValidateCommand(n, requestmsg) == nil {
					client := requestmsg.Header.From
					_, ok := n.Execution_log[client][requestmsg.Body.(*common.Request).Timestamp]

					if ok {
						var msg common.Message
						msg.Header.From = n.Me
						msg.Header.To = client
						msg.Header.Command = common.CmdReply

						var reply common.Reply
						reply.View = n.Execution_log[client][requestmsg.Body.(*common.Request).Timestamp].View
						reply.Seqnum = n.Execution_log[client][requestmsg.Body.(*common.Request).Timestamp].Seqnum
						reply.Timestamp = requestmsg.Body.(*common.Request).Timestamp
						reply.Result = n.Execution_log[client][requestmsg.Body.(*common.Request).Timestamp].Result

						msg.Body = &reply

						digest, err := crypto_tool.MakeDigest(msg.Body)
						if err != nil {
							return fmt.Errorf("Make Prepare message Digest Error:%w", err)
						}

						sig, err := crypto_tool.SignDigest(digest, n.Key_list, crypto_tool.Hmac)
						if err != nil {
							return fmt.Errorf("Sign Prepare message Digest Error:%w", err)
						}

						msg.Header.Signature = sig

						n.Send(msg)

					} else {
						requestmsg.Header.To = n.State.LeaderNode
						requestmsg.Header.From = n.Me

						n.Send(requestmsg)

						if timer == nil {
							timer = time.NewTimer(time.Duration(NodeTimeUp) * time.Second)
						}
					}
				}

			case <-func() <-chan time.Time {
				if timer != nil {
					return timer.C
				}
				return nil
			}():
				return ErrTimeOut
			}
		}

		if prepreparemsg.Body.(*common.PrePrepare).NewViewFlg {
			oldpreprepare, ok := n.Message_log.PrePrepare[prepreparemsg.Body.(*common.PrePrepare).Seqnum]
			if ok {
				n.State.PrePrepare_msg = oldpreprepare
				n.State.Seqnum = oldpreprepare.Body.(*common.PrePrepare).Seqnum
				n.State.Client_timestamp = oldpreprepare.Body.(*common.PrePrepare).Client_message.Timestamp
				n.State.Client_message_digest = oldpreprepare.Body.(*common.PrePrepare).Client_message_digest
			} else {
				n.State.PrePrepare_msg = prepreparemsg
				n.State.Seqnum = prepreparemsg.Body.(*common.PrePrepare).Seqnum
				n.State.Client_message_digest = prepreparemsg.Body.(*common.PrePrepare).Client_message_digest
			}

		} else {
			n.State.PrePrepare_msg = prepreparemsg
			n.State.Seqnum = prepreparemsg.Body.(*common.PrePrepare).Seqnum
			n.State.Client_timestamp = prepreparemsg.Body.(*common.PrePrepare).Client_message.Timestamp
			n.State.Client_message_digest = prepreparemsg.Body.(*common.PrePrepare).Client_message_digest
		}

	} else {
		return fmt.Errorf("Bad Roll")
	}

	n.Message_log.SetLog(n, common.CmdPrePrepare)

	return nil

}

func prepare(n *node.Node, caller string) error {

	n.State.Phase = node.PhasePrepared

	if caller == "f" { //follower action
		var msg common.Message
		msg.Header.From = n.Me
		msg.Header.To = "BC"
		msg.Header.Command = common.CmdPrepare

		var prepare common.Prepare
		prepare.View = n.State.View
		prepare.Seqnum = n.State.Seqnum
		prepare.Client_message_digest = n.State.Client_message_digest

		msg.Body = &prepare

		digest, err := crypto_tool.MakeDigest(msg.Body)
		if err != nil {
			return fmt.Errorf("Make Prepare message Digest Error:%w", err)
		}

		sig, err := crypto_tool.SignDigest(digest, n.Key_list, crypto_tool.Hmac)
		if err != nil {
			return fmt.Errorf("Sign Prepare message Digest Error:%w", err)
		}

		msg.Header.Signature = sig

		n.Send(msg)

		n.State.PrePare_list = append(n.State.PrePare_list, msg)

	} else if caller != "l" {
		return fmt.Errorf("Bad Roll")
	}

	//all node action

	var preparemsg common.Message
	var preparesubset = []common.Message{}

	for len(n.State.PrePare_list) != threshold_high {
		preparemsg = <-prepare_qee

		if n.State.Seqnum < preparemsg.Body.(*common.Prepare).Seqnum {
			preparesubset = append(preparesubset, preparemsg)
			continue
		}

		err := ValidateCommand(n, preparemsg)
		if err == nil {
			n.State.PrePare_list = append(n.State.PrePare_list, preparemsg)
		}
	}

	for _, v := range preparesubset {
		prepare_qee <- v
	}

	n.Message_log.SetLog(n, common.CmdPrepare)

	return nil
}

func commit(n *node.Node) error {

	n.State.Phase = node.PhaseCommitted

	var msg common.Message
	msg.Header.From = n.Me
	msg.Header.To = "BC"
	msg.Header.Command = common.CmdCommit

	var commit common.Commit
	commit.View = n.State.View
	commit.Seqnum = n.State.Seqnum
	commit.Client_message_digest = n.State.Client_message_digest

	msg.Body = &commit

	digest, err := crypto_tool.MakeDigest(msg.Body)
	if err != nil {
		return fmt.Errorf("Make Prepare message Digest Error:%w", err)
	}

	sig, err := crypto_tool.SignDigest(digest, n.Key_list, crypto_tool.Hmac)
	if err != nil {
		return fmt.Errorf("Sign Prepare message Digest Error:%w", err)
	}

	msg.Header.Signature = sig

	n.Send(msg)

	n.State.Commit_list = append(n.State.Commit_list, msg)

	//Receive

	var commitmsg common.Message
	var subset = []common.Message{}

	for len(n.State.Commit_list) != threshold_high {
		if len(n.State.Commit_list) == threshold_low {
			n.State.Committed = true
		}

		commitmsg = <-commit_qee

		if n.State.Seqnum < commitmsg.Body.(*common.Commit).Seqnum {
			subset = append(subset, commitmsg)
			continue
		}

		err := ValidateCommand(n, commitmsg)
		if err == nil {
			n.State.Commit_list = append(n.State.Commit_list, commitmsg)
		}

	}

	n.State.Committed_local = true

	for _, v := range subset {
		commit_qee <- v
	}

	n.Message_log.SetLog(n, common.CmdCommit)

	return nil

}

func reply(n *node.Node) error {

	n.State.Phase = node.PhaseReply

	if noop(n.State.Client_message_digest) {
		return nil
	}

	var msg common.Message
	msg.Header.From = n.Me
	msg.Header.To = n.State.PrePrepare_msg.Body.(*common.PrePrepare).Client_message.Client
	msg.Header.Command = common.CmdReply

	var reply common.Reply
	reply.View = n.State.View
	reply.Seqnum = n.State.Seqnum
	reply.Timestamp = n.State.Client_timestamp
	reply.Result = "hogehoge"

	msg.Body = &reply

	n.Execution_log.Add(msg.Header.To, reply.Timestamp, reply)

	digest, err := crypto_tool.MakeDigest(msg.Body)
	if err != nil {
		return fmt.Errorf("Make Prepare message Digest Error:%w", err)
	}

	sig, err := crypto_tool.SignDigest(digest, n.Key_list, crypto_tool.Hmac)
	if err != nil {
		return fmt.Errorf("Sign Prepare message Digest Error:%w", err)
	}

	msg.Header.Signature = sig

	n.Send(msg)

	return nil

}

func checkpoint(n *node.Node, lastseq uint64) error {
	n.State.Checkpoint_list = []common.Message{}

	var msg common.Message
	msg.Header.From = n.Me
	msg.Header.To = "BC"
	msg.Header.Command = common.CmdCheckPoint

	var checkpoint common.CheckPoint
	checkpoint.LastSeqnum = lastseq

	checkpoint.StateDigest = []byte("hoge")

	msg.Body = &checkpoint

	digest, err := crypto_tool.MakeDigest(msg.Body)
	if err != nil {
		return fmt.Errorf("Make Prepare message Digest Error:%w", err)
	}

	sig, err := crypto_tool.SignDigest(digest, n.Key_list, crypto_tool.Ed)
	if err != nil {
		return fmt.Errorf("Sign Prepare message Digest Error:%w", err)
	}

	msg.Header.Signature = sig

	n.Send(msg)
	n.State.Checkpoint_list = append(n.State.Checkpoint_list, msg)

	var checkpointmsg common.Message

	for len(n.State.Checkpoint_list) != (threshold_high - 1) {

		checkpointmsg = <-CheckPoint_qee

		if checkpointmsg.Body.(*common.CheckPoint).LastSeqnum != lastseq {
			continue
		}

		if !slices.Equal(checkpointmsg.Body.(*common.CheckPoint).StateDigest, msg.Body.(*common.CheckPoint).StateDigest) {
			continue
		}

		n.State.Checkpoint_list = append(n.State.Checkpoint_list, checkpointmsg)
	}

	n.Message_log.GC(lastseq)

	n.State.GC_flg = false
	n.State.Last_checkpoint = lastseq

	return nil

}

func init_state(n *node.Node) {

	n.State.Last_Seqnum = n.State.Seqnum
	n.State.Committed = false
	n.State.Committed_local = false

	n.State.Client_message_digest = []byte{}
	n.State.PrePare_list = []common.Message{}
	n.State.Commit_list = []common.Message{}
}
