package transmission

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"log"
	"math/rand"
	"mynode/pkg/common"
	"mynode/pkg/logger"
	"net"
)

func Transmission_control(send_qee <-chan common.Message, receive_qee chan<- common.Message, log_qee chan<- logger.Log, PORT string) {

	laddr, err := net.ResolveUDPAddr("udp4", ":"+PORT)
	if err != nil {
		panic(err)
	}

	listen_conn, err := net.ListenUDP("udp4", laddr)
	if err != nil {
		panic(err)
	}
	defer listen_conn.Close()

	send_conn, err := net.ListenUDP("udp4", nil)
	if err != nil {
		log.Fatal(err)
	}

	gob.Register(&common.Request{})
	gob.Register(&common.Reply{})
	gob.Register(&common.PrePrepare{})
	gob.Register(&common.Prepare{})
	gob.Register(&common.Commit{})
	gob.Register(&common.CheckPoint{})
	gob.Register(&common.ViewChange{})
	gob.Register(&common.NewView{})

	go send_UDP(send_qee, send_conn, log_qee)
	go recive_UDP(receive_qee, listen_conn, log_qee)

	select {}
}

func send_UDP(send_qee <-chan common.Message, conn *net.UDPConn, log_qee chan<- logger.Log) {
	var msgID uint32
	var chunkIdx uint16
	var totalChunks uint16

	for send_content := range send_qee {

		var buf bytes.Buffer
		enc := gob.NewEncoder(&buf)
		if err := enc.Encode(send_content); err != nil {
			log.Printf("[SendUDP] Gob encode failed: %v", err)
			continue
		}

		toaddr, err := nodenametoaddr(send_content.Header.To)
		if err != nil {
			log.Printf("[SendUDP] resolve node name failed: %v", err)
			continue
		}

		udpAddr, err := net.ResolveUDPAddr("udp4", toaddr)
		if err != nil {
			log.Printf("[SendUDP] resolve addr failed: %v", err)
			continue
		}

		if len(buf.Bytes()) < 1200 {
			msgID = 0
			chunkIdx = 1
			totalChunks = 1

			_, err = conn.WriteToUDP(SerializeChunk(msgID, chunkIdx, totalChunks, buf.Bytes()), udpAddr)
			if err != nil {
				log.Printf("[SendUDP] write failed: %v", err)
				continue
			}
		} else {

			totalChunks = uint16(len(buf.Bytes())/1200 + 1)
			msgID = rand.Uint32()
			chunkIdx = 1

			for start := 0; start < len(buf.Bytes()); start += 1200 {

				end := start + 1200
				if end > len(buf.Bytes()) {
					end = len(buf.Bytes())
				}

				partition := buf.Bytes()[start:end]
				_, err = conn.WriteToUDP(SerializeChunk(msgID, chunkIdx, totalChunks, partition), udpAddr)
				if err != nil {
					log.Printf("[SendUDP] write failed: %v", err)
					continue
				}

				chunkIdx++

			}

		}

		logger.MSLogset(log_qee, send_content, logger.Send)
	}
}

func recive_UDP(receive_qee chan<- common.Message, conn net.PacketConn, log_qee chan<- logger.Log) {
	buffer := make([]byte, 65535)

	pendingChunks := make(map[uint32]map[uint16][]byte)
	totalList := make(map[uint32]uint16)

	for {
		length, receive_addr, err := conn.ReadFrom(buffer)
		if err != nil {
			log.Printf("[ReciveUDP] receive failed: %v", err)
			continue
		}

		msgID, chunkIdx, totalChunks, payload, err := ParseChunk(buffer[:length])
		if err != nil {
			log.Printf("[ReciveUDP] ParseChunk failed: %v", err)
			continue
		}

		if totalChunks > 1 {
			if _, ok := pendingChunks[msgID]; !ok {
				pendingChunks[msgID] = make(map[uint16][]byte)
				totalList[msgID] = totalChunks
			}

			if _, ok := pendingChunks[msgID][chunkIdx]; ok {
				log.Printf("[ReciveUDP] duplicate chunk: msgID=%v chunkIdx=%v", msgID, chunkIdx)
				continue
			}

			pendingChunks[msgID][chunkIdx] = payload

			if uint16(len(pendingChunks[msgID])) != totalList[msgID] {
				continue
			}

			payload = []byte{}
			for i := uint16(1); i <= totalList[msgID]; i++ {
				payload = append(payload, pendingChunks[msgID][i]...)
			}

			delete(pendingChunks, msgID)
			delete(totalList, msgID)
		}

		data := bytes.NewBuffer(payload)
		dec := gob.NewDecoder(data)

		var msg common.Message
		if err := dec.Decode(&msg); err != nil {
			log.Printf("[ReciveUDP] Gob decode failed: %v", err)
			continue
		}

		fromaddr, _ := addrtonodename(receive_addr.String())
		if msg.Header.From != fromaddr {
			log.Printf("[UDP] from mismatch: msg.From=%s addr=%s", msg.Header.From, fromaddr)
			continue
		}

		receive_qee <- msg
		logger.MSLogset(log_qee, msg, logger.Receive)
	}
}

func SerializeChunk(msgID uint32, chunkIdx uint16, totalChunks uint16, payload []byte) []byte {
	buf := make([]byte, 8+len(payload))
	binary.BigEndian.PutUint32(buf[0:4], msgID)
	binary.BigEndian.PutUint16(buf[4:6], chunkIdx)
	binary.BigEndian.PutUint16(buf[6:8], totalChunks)
	copy(buf[8:], payload)
	return buf
}

func ParseChunk(data []byte) (msgID uint32, chunkIdx uint16, totalChunks uint16, payload []byte, err error) {
	if len(data) < 8 {
		err = errors.New("data too short")
		return
	}
	msgID = binary.BigEndian.Uint32(data[0:4])
	chunkIdx = binary.BigEndian.Uint16(data[4:6])
	totalChunks = binary.BigEndian.Uint16(data[6:8])
	payload = make([]byte, len(data)-8)
	copy(payload, data[8:])
	return
}
