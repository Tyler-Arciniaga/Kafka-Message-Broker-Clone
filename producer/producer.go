package main

import (
	"Kafka_Practice/models"
	"bufio"
	"encoding/binary"
	"encoding/json"
	"log/slog"
	"net"
	"os"
)

type Producer struct{}

func main() {
	p := Producer{}
	p.StartProducer()
}

func (p Producer) StartProducer() {
	conn, err := net.Dial("tcp", ":8080")
	if err != nil {
		slog.Error("ERROR connecting to broker server", "err", err)
	}

	slog.Info("new producer has connected to message broker")
	defer func() {
		if v := recover(); v != nil {
			p.CleanUpProducer(conn)
		}
	}()

	p.DeclareProducer(conn)
	p.SendProducerMessages(conn)
}

func (p Producer) DeclareProducer(conn net.Conn) {
	regRequest := models.RegisterRequest{ClientType: models.Producer}
	bytes, err := json.Marshal(regRequest)
	if err != nil {
		slog.Error("ERROR marshalling registration request", "err", err)
	}

	binary.Write(conn, binary.BigEndian, int32(len(bytes)))
	conn.Write(bytes)
}

func (p Producer) SendProducerMessages(conn net.Conn) {
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		line := scanner.Bytes()

		producerMessage := models.BrokerRequest{RequestType: models.Produce, Payload: line}
		bytes, err := json.Marshal(producerMessage)
		if err != nil {
			//TODO error handling
		}

		//prefix with byte length before sending consume request
		byteLen := int32(len(bytes))
		binary.Write(conn, binary.BigEndian, byteLen)

		conn.Write(bytes)
	}
}

func (p Producer) CleanUpProducer(conn net.Conn) {
	conn.Close()
}
