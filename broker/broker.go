package main

import (
	"Kafka_Practice/models"
	"encoding/binary"
	"encoding/json"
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

	for {
		conn, err := ln.Accept()
		if err != nil {
			//TODO error handling here
		}

		go b.HandleNewConn(conn)
	}
}

func (b *Broker) HandleNewConn(conn net.Conn) {
	bytes, err := io.ReadAll(conn)
	if err != nil {
		//TODO error handling
	}

	var req models.BrokerRequest
	json.Unmarshal(bytes, &req)

	switch req.RequestType {
	case models.Produce:
		//TODO handle produce
		b.AOL = append(b.AOL, req.Payload) //append new producer message to AOL
		//TODO maybe give an ACK to producer
	case models.Consume:
		//TODO handle consume
		offset := binary.BigEndian.Uint64(req.Payload)
		consumedMessages := b.AOL[offset:]
		bytes, err := json.Marshal(consumedMessages)
		if err != nil {
			//TODO error handling
		}
		conn.Write(bytes)
	}

}
