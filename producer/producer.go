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

func main() {
	conn, err := net.Dial("tcp", ":8080")
	if err != nil {
		slog.Error("ERROR connecting to broker server", "err", err)
	}

	slog.Info("new producer has connected to message broker")
	defer func() {
		if v := recover(); v != nil {
			CleanUpProducer(conn)
		}
	}()

	DeclareProducer(conn)
	SendProducerMessages(conn)
}

func DeclareProducer(conn net.Conn) {
	conn.Write([]byte("p"))
}

func SendProducerMessages(conn net.Conn) {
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

func CleanUpProducer(conn net.Conn) {
	conn.Close()
}
