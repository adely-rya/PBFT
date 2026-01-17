package algorithm

import (
	"fmt"
	"log"
	"mynode/pkg/algorithm/crypto_tool"
	"mynode/pkg/common"
	"mynode/pkg/node"
	"slices"
)

func ValidateCommon(node *node.Node, msg common.Message) error {
	digest, err := crypto_tool.MakeDigest(msg.Body)

	if err != nil { //make digest failed
		return fmt.Errorf("Generate digest error :%v %w", msg.Body, err)
	}

	var mode crypto_tool.Sign_mode

	switch msg.Header.Command {
	case common.CmdViewChange:
		mode = crypto_tool.Ed
	case common.CmdNewView:
		mode = crypto_tool.Ed
	case common.CmdCheckPoint:
		mode = crypto_tool.Ed
	case common.CmdPrePrepare:
		if msg.Body.(*common.PrePrepare).NewViewFlg {
			log.Println("new view preprepare")
			mode = crypto_tool.Ed
		} else {
			mode = crypto_tool.Hmac
		}
	default:
		mode = crypto_tool.Hmac
	}

	if !crypto_tool.Verify_message(msg.Header.Signature, digest, msg.Header.From, node.Key_list, mode) {
		return fmt.Errorf("cmd = %v mode = %v:%v", msg.Header.Command, mode, msg.Body)
	}

	return nil
}

func ValidateCommand(node *node.Node, msg common.Message) error {
	switch msg.Header.Command {
	case common.CmdRequest:
		return validateRequest(node, msg.Body)

	case common.CmdReply:
		return validateReply(node, msg.Body)

	case common.CmdPrePrepare:
		return validatePrePrepare(node, msg.Body)

	case common.CmdPrepare:
		return validatePrepare(node, msg.Body)

	case common.CmdCommit:
		return validateCommit(node, msg.Body)

	case common.CmdViewChange:
		return validateViewChange(node, msg.Body)

	case common.CmdNewView:
		return validateNewView(node, msg.Body)

	default:
		return fmt.Errorf("Header command is not collect %v", msg)
	}
}

func validateRequest(node *node.Node, body common.MessageBody) error {
	return nil
}

func validatePrePrepare(node *node.Node, body common.MessageBody) error {
	var request *common.Request
	request = body.(*common.PrePrepare).Client_message

	digest, err := crypto_tool.MakeDigest(request)
	if err != nil {
		return fmt.Errorf("Make Request message Digest Error:%w", err)
	}

	if !slices.Equal(digest, body.(*common.PrePrepare).Client_message_digest) {
		return fmt.Errorf("Digest is Bad")
	}

	if body.(*common.PrePrepare).View != node.State.View {
		return fmt.Errorf("View number is Bad")
	}

	node.Message_log.Mu.Lock()
	value, ok := node.Message_log.PrePrepare[body.(*common.PrePrepare).Seqnum]
	if ok {
		if !slices.Equal(value.Body.(*common.PrePrepare).Client_message_digest, body.(*common.PrePrepare).Client_message_digest) {
			node.Message_log.Mu.Unlock()
			return fmt.Errorf("PrePrepare message already exists")
		}
	}
	node.Message_log.Mu.Unlock()

	if !(node.State.Last_checkpoint < body.(*common.PrePrepare).Seqnum &&
		body.(*common.PrePrepare).Seqnum < (node.State.Last_checkpoint+uint64(k))) {
		return fmt.Errorf("Sequense number is bad, %d<%d<%d", node.State.Last_checkpoint, body.(*common.PrePrepare).Seqnum, node.State.Last_checkpoint+uint64(k))
	}

	return nil

}

func validatePrepare(node *node.Node, body common.MessageBody) error {

	if node.State.Seqnum > body.(*common.Prepare).Seqnum {
		return fmt.Errorf("Old Seqnum")
	}

	if body.(*common.Prepare).View != node.State.View {
		return fmt.Errorf("View number is Bad")
	}

	node.Message_log.Mu.Lock()
	if !slices.Equal(node.Message_log.PrePrepare[body.(*common.Prepare).Seqnum].Body.(*common.PrePrepare).Client_message_digest, body.(*common.Prepare).Client_message_digest) {
		node.Message_log.Mu.Unlock()
		return fmt.Errorf("Message diget is not mutch with Preprepare")
	}
	node.Message_log.Mu.Unlock()

	if !(node.State.Last_checkpoint <= body.(*common.Prepare).Seqnum &&
		body.(*common.Prepare).Seqnum <= (node.State.Last_checkpoint+uint64(k))) {
		return fmt.Errorf("Sequense number is bad, %d<%d<%d", node.State.Last_checkpoint, body.(*common.Prepare).Seqnum, node.State.Last_checkpoint+uint64(k))
	}

	return nil

}

func validateCommit(node *node.Node, body common.MessageBody) error {

	if node.State.Seqnum > body.(*common.Commit).Seqnum {
		return fmt.Errorf("Old Seqnum")
	}

	if body.(*common.Commit).View != node.State.View {
		return fmt.Errorf("View number is Bad")
	}

	if !(node.State.Last_checkpoint <= body.(*common.Commit).Seqnum &&
		body.(*common.Commit).Seqnum <= (node.State.Last_checkpoint+uint64(k))) {
		return fmt.Errorf("Sequense number is bad, %d<%d<%d", node.State.Last_checkpoint, body.(*common.Commit).Seqnum, node.State.Last_checkpoint+uint64(k))
	}

	return nil

}

func validateReply(node *node.Node, body common.MessageBody) error {

	if node.State.Client_clock != body.(*common.Reply).Timestamp {
		return fmt.Errorf("Bad timestamp %d", body.(*common.Reply).Timestamp)
	}

	return nil
}

func validateViewChange(node *node.Node, body common.MessageBody) error {
	if body.(*common.ViewChange).NewView != node.State.View {
		return fmt.Errorf("Bad view: my view = %d,msg view = %d", node.State.View, body.(*common.ViewChange).NewView)
	}

	return nil
}

func validateNewView(node *node.Node, body common.MessageBody) error {
	return nil
}
