package common

var Max_buffer int = 900

// 共通インターフェース
type MessageBody interface {
	Type() CommandType
}

// メッセージ
type Message struct {
	Header Header
	Body   MessageBody
}

// CommandType 定義
type CommandType uint8

const (
	CmdRequest CommandType = iota
	CmdReply
	CmdPrePrepare
	CmdPrepare
	CmdCommit
	CmdCheckPoint
	CmdViewChange
	CmdNewView
)

// Header
type Header struct {
	To        string
	From      string
	Command   CommandType
	Signature []byte
}

// Operation
type Operation struct{}

// 各種メッセージ型

type Request struct {
	Operation Operation
	Timestamp uint64
	Client    string
}

func (r *Request) Type() CommandType { return CmdRequest }

type Reply struct {
	View      uint64
	Seqnum    uint64
	Timestamp uint64
	Result    string
}

func (r *Reply) Type() CommandType { return CmdReply }

type PrePrepare struct {
	View                  uint64
	Seqnum                uint64
	Client_message_digest []byte
	Client_message        *Request
	NewViewFlg            bool
}

func (p *PrePrepare) Type() CommandType { return CmdPrePrepare }

type Prepare struct {
	View                  uint64
	Seqnum                uint64
	Client_message_digest []byte
}

func (p *Prepare) Type() CommandType { return CmdPrepare }

type Commit struct {
	View                  uint64
	Seqnum                uint64
	Client_message_digest []byte
}

func (c *Commit) Type() CommandType { return CmdCommit }

type CheckPoint struct {
	LastSeqnum  uint64
	StateDigest []byte
}

func (c *CheckPoint) Type() CommandType { return CmdCheckPoint }

type ViewChange struct {
	NewView               uint64
	StableCheckPoint      uint64
	CheckPointCertificate []Message
	PrePreparelist        map[uint64]Message
	PreParelist           map[uint64][]Message
}

func (v *ViewChange) Type() CommandType { return CmdViewChange }

type NewView struct {
	NewView       uint64
	Viewchangemsg []Message
	O             []Message
}

func (n *NewView) Type() CommandType { return CmdNewView }
