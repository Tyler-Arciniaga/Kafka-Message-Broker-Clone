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
	ConsumerOffsets map[net.Conn]int64
}

func main() {
	b := Broker{AOL: [][]byte{}, ConsumerOffsets: make(map[net.Conn]int64)}
	b.StartBroker()
}

func (b *Broker) StartBroker() {
	b.RebuildMemory()
	ln, err := net.Listen("tcp", ":8080")
	if err != nil {
		slog.Error("ERR starting broker server", "err", err)
	}

	slog.Info("Starting message broker server on port :8080")

	for {
		conn, err := ln.Accept()
		if err != nil {
			//TODO error handling here
		}

		go b.HandleNewConn(conn)
	}
}

func (b *Broker) RebuildMemory() {
	logContent, err := os.ReadFile("log.txt")
	if err != nil {
		slog.Error("ERROR reading log file for rebuild process", "err", err)
	}

	messageStart := 0
	for i, v := range logContent {
		if v == '\n' {
			b.AOL = append(b.AOL, logContent[messageStart:i])
			messageStart = i + 1
		}
	}

	for _, v := range b.AOL {
		fmt.Println(string(v))
	}
}

func (b *Broker) HandleNewConn(conn net.Conn) {
	slog.Info("new connection established")
	var reqLength int32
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
			slog.Info("new consumer request recieved!", "req", req)
			offset := binary.BigEndian.Uint64(req.Payload)
			fmt.Println(offset)
			consumedMessages := b.AOL[offset:]
			bytes, err := json.Marshal(consumedMessages)
			if err != nil {
				//TODO error handling
			}

			byteLen := int32(len(bytes))
			binary.Write(conn, binary.BigEndian, byteLen)
			conn.Write(bytes)
		}
	}
}

func (b *Broker) HandleProduceRequest(req models.BrokerRequest) {
	slog.Info("new producer message recieved!", "msg", string(req.Payload))

	b.AppendToLog(req.Payload)
	b.AppendToMemory(req.Payload)
	//TODO maybe give an ACK to producer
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
