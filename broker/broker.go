package main

import (
	"Kafka_Practice/models"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
)

type Broker struct {
	AOL             [][]byte
	ConsumerOffsets map[string]int32
}

func main() {
	b := Broker{AOL: [][]byte{}, ConsumerOffsets: make(map[string]int32)}
	b.StartBroker()
}

func (b *Broker) StartBroker() {
	hostname, _ := os.Hostname()
	fmt.Println("Hostname:", hostname)

	b.RebuildMemory()
	ln, err := net.Listen("tcp", ":8080")
	if err != nil {
		slog.Error("ERR starting broker server", "err", err)
	}

	slog.Info("Starting message broker server on port :8080")

	for {
		conn, err := ln.Accept()
		if err != nil {
			slog.Error("ERROR establishing connection with new client", "err", err)
		}

		go b.HandleNewConn(conn)
	}
}

func (b *Broker) RebuildMemory() {
	slog.Info("Rebuilding memory from disk files")

	logContent, err := os.ReadFile("log.txt")
	if err != nil {
		slog.Error("ERROR reading log file for rebuild process, file may not exist yet", "err", err)
	}

	messageStart := 0
	for i, v := range logContent {
		if v == '\n' {
			b.AOL = append(b.AOL, logContent[messageStart:i])
			messageStart = i + 1
		}
	}

	offsetContent, err := os.ReadFile("offsets.txt")
	if err != nil {
		slog.Error("ERROR reading log file for rebuild process, file may not exist yet", "err", err)
	}

	lineStart := 0
	var consumerOffsetPair models.ConsumerOffsetPair
	for i, v := range offsetContent {
		if v == '\n' {
			json.Unmarshal(offsetContent[lineStart:i], &consumerOffsetPair)
			b.ConsumerOffsets[consumerOffsetPair.ConsumerID] = consumerOffsetPair.Offset
			lineStart = i + 1
		}
	}

}

func (b *Broker) SendConsumerOffset(conn net.Conn, consumerID string) {
	offset, ok := b.ConsumerOffsets[consumerID]
	if !ok {
		binary.Write(conn, binary.BigEndian, int32(0))
	} else {
		binary.Write(conn, binary.BigEndian, offset)
	}
}

func (b *Broker) HandleNewConn(conn net.Conn) {
	slog.Info("new connection established")

	var reqLength int32
	binary.Read(conn, binary.BigEndian, &reqLength)
	buf := make([]byte, reqLength)

	io.ReadFull(conn, buf)

	var regReq models.RegisterRequest
	json.Unmarshal(buf, &regReq)

	if regReq.ClientType == models.Consumer {
		consumerID, ok := regReq.Payload.(string)
		if !ok {
			slog.Error("ERROR consumer registration request did not properly specify consumer ID")
		}
		b.SendConsumerOffset(conn, consumerID)
	}

	var req models.BrokerRequest
	for {
		err := binary.Read(conn, binary.BigEndian, &reqLength)
		if err != nil {
			//TODO error handling
		}

		buf := make([]byte, reqLength)
		_, err = io.ReadFull(conn, buf)
		if err != nil {
			slog.Error("ERROR reading incoming request into buffer")
		}

		err = json.Unmarshal(buf, &req)
		if err != nil {
			slog.Error("ERROR unmarshalling byte buffer into broker request")
		}

		switch req.RequestType {
		case models.Produce:
			b.HandleProduceRequest(req)
		case models.Consume:
			//TODO handle consume
			b.HandleConsumeRequest(conn, req)
		}
	}
}

func (b *Broker) HandleConsumeRequest(conn net.Conn, req models.BrokerRequest) {
	slog.Info("new consumer request recieved!", "req", req)

	offset := binary.BigEndian.Uint64(req.Payload)
	consumedMessages := b.AOL[offset:]

	resp := models.ConsumeResponse{Messages: consumedMessages, LastMessageOffset: int32(len(b.AOL) - 1)}
	bytes, _ := json.Marshal(resp)

	byteLen := int32(len(bytes))
	binary.Write(conn, binary.BigEndian, byteLen)
	conn.Write(bytes)

	var newConsumerOffset int32
	binary.Read(conn, binary.BigEndian, &newConsumerOffset)
	b.CommitNewOffset(req, newConsumerOffset)
}

func (b *Broker) CommitNewOffset(req models.BrokerRequest, newOffset int32) {
	b.ConsumerOffsets[req.ConsumerID] = newOffset //in memory

	file, err := os.OpenFile("offsets.txt", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		slog.Error("ERROR interacting with log file", "err", err)
	}
	defer file.Close()

	consumerPair, _ := json.Marshal(models.ConsumerOffsetPair{ConsumerID: req.ConsumerID, Offset: newOffset})
	newOffsetsAppend := append(consumerPair, '\n')
	file.Write(newOffsetsAppend)
}

func (b *Broker) HandleProduceRequest(req models.BrokerRequest) {
	slog.Info("new producer message recieved!", "msg", string(req.Payload))

	b.AppendToLog(req.Payload)
	b.AppendToMemory(req.Payload)

	//send to followers

}

func (b *Broker) AppendToLog(message []byte) {
	file, err := os.OpenFile("log.txt", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		slog.Error("ERROR interacting with log file", "err", err)
	}
	defer file.Close()

	newLogAppend := append(message, '\n')

	file.Write(newLogAppend)
}

func (b *Broker) AppendToMemory(message []byte) {
	b.AOL = append(b.AOL, message) //append new producer message to AOL
}
