package logger

import (
	"bufio"
	"encoding/json"
	"mynode/pkg/common"
	"os"
)

type Log struct {
	str           string
	Operation     string
	To            string
	From          string
	Command       string
	Seqnum        uint64
	Client_seqnum uint64
}

type LogOperation uint8

const (
	Send LogOperation = iota
	Receive
)

type mode uint8

const (
	Test mode = iota
	Performance
)

func Logger(log_qee <-chan Log, filepath string, mode mode) {

	if _, err := os.Stat(filepath); err == nil {
		if err := os.Remove(filepath); err != nil {
			panic(err)
		}
	} else if !os.IsNotExist(err) {
		panic(err)
	}

	file, err := os.OpenFile(filepath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)

	if err != nil {
		panic(err)
	}

	defer file.Close()

	writer := bufio.NewWriterSize(file, 4096)

	for {
		log := <-log_qee

		if mode == Performance {
			continue
		}

		if log.str != "" {
			writer.Write([]byte(log.str))
			writer.WriteByte('\n')
			writer.Flush()
			continue
		}

		json_log, err := json.Marshal(log)
		if err != nil {
			panic(err)
		}

		writer.Write(json_log)
		writer.WriteByte('\n')
		writer.Flush()
	}

}

func MSLogset(Log_ch chan<- Log, msg common.Message, op LogOperation) {

	var log Log

	var cmdStr string

	switch msg.Body.Type() {
	case common.CmdRequest:
		cmdStr = "Request"
		log.Client_seqnum = msg.Body.(*common.Request).Timestamp

	case common.CmdReply:
		cmdStr = "Reply"
		log.Seqnum = msg.Body.(*common.Reply).Seqnum
		log.Client_seqnum = msg.Body.(*common.Reply).Timestamp

	case common.CmdPrePrepare:
		cmdStr = "PrePrepare"
		log.Seqnum = msg.Body.(*common.PrePrepare).Seqnum
		log.Client_seqnum = msg.Body.(*common.PrePrepare).Client_message.Timestamp

	case common.CmdPrepare:
		cmdStr = "Prepare"
		log.Seqnum = msg.Body.(*common.Prepare).Seqnum

	case common.CmdCommit:
		cmdStr = "Commit"
		log.Seqnum = msg.Body.(*common.Commit).Seqnum

	case common.CmdCheckPoint:
		cmdStr = "CheckPoint"

	case common.CmdNewView:
		cmdStr = "Newview"

	case common.CmdViewChange:
		cmdStr = "ViewChange"

	default:
		cmdStr = "Unknown"
	}

	log.To = msg.Header.To
	log.From = msg.Header.From
	log.Command = cmdStr
	log.str = ""

	switch op {
	case Send:
		log.Operation = "Send"
	case Receive:
		log.Operation = "Receive"
	}

	Log_ch <- log
}

func STRLogset(Log_ch chan<- Log, msg string) {
	var log Log
	log.str = msg

	Log_ch <- log
}
