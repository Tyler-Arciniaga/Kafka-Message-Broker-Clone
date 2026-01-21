package main

import (
	"Kafka_Practice/models"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
)

type Broker struct {
	AOL [][]byte
}

func main() {
	b := Broker{AOL: [][]byte{}}
	b.StartBroker()
}

func (b *Broker) StartBroker() {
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
			//TODO handle produce
			slog.Info("new producer message recieved!", "msg", string(req.Payload))
			b.AOL = append(b.AOL, req.Payload) //append new producer message to AOL
			//TODO maybe give an ACK to producer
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
