package main

import (
	"encoding/json"
	"io"
	"log/slog"
	"net"
)

type RequestType int

const (
	Produce RequestType = iota
	Consume
)

type Broker struct {
	AOL [][]byte
}

type BrokerRequest struct {
	RequestType RequestType `json:"RequestType"`
	Payload     []byte      `json:"Payload"` //depending on request type this will either be an entire message (Produce) or message offset (consume)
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

	var req BrokerRequest
	json.Unmarshal(bytes, &req)

	switch req.RequestType {
	case Produce:
		//TODO handle produce
	case Consume:
		//TODO handle consume
	}

}
