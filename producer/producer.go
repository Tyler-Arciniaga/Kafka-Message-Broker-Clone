package main

import (
	"Kafka_Practice/models"
	"bufio"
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
	defer func() {
		if v := recover(); v != nil {
			CleanUpProducer(conn)
		}
	}()

	SendProducerMessages(conn)
}

func SendProducerMessages(conn net.Conn) {
	scanner := bufio.NewScanner(os.Stdin)
	for {
		line := scanner.Bytes()
		producerMessage := models.BrokerRequest{RequestType: models.Produce, Payload: line}
		bytes, err := json.Marshal(producerMessage)
		if err != nil {
			//TODO error handling
		}

		conn.Write(bytes)
	}
}

func CleanUpProducer(conn net.Conn) {
	conn.Close()
}
