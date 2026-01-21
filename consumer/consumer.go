package main

import (
	"Kafka_Practice/models"
	"bufio"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strconv"
)

type Consumer struct {
	Offset int32
}

func main() {
	c := Consumer{}
	c.Start()
}

func (c *Consumer) Start() {
	conn, err := net.Dial("tcp", ":8080")
	if err != nil {
		slog.Error("ERROR connecting to broker server", "err", err)
	}

	slog.Info("new consumer has connected to message broker")
	defer func() {
		if v := recover(); v != nil {
			c.CleanUpConsumer(conn)
		}
	}()

	c.FetchConsumerOffset(conn)
	c.SendConsumerRequest(conn)
}

func (c *Consumer) FetchConsumerOffset(conn net.Conn) {
	conn.Write([]byte("Consumer1")) // hard coded consumer ID for development purposes

	var consumerOffset int32
	err := binary.Read(conn, binary.BigEndian, &consumerOffset)
	if err != nil {
		slog.Error("ERROR recieving consumer offset from message broker", "err", err)
	}

	fmt.Println("offset is", consumerOffset)
	c.Offset = consumerOffset
}

func (c *Consumer) SendConsumerRequest(conn net.Conn) {
	var messageLen int32
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		offset, err := strconv.Atoi(scanner.Text())
		if err != nil {
			slog.Error("ERROR", "err", err)
		}

		b := make([]byte, 8)
		binary.BigEndian.PutUint64(b, uint64(offset)) //assumes offset specified by consumer is always non-negative
		consumerRequest := models.BrokerRequest{RequestType: models.Consume, Payload: b}
		bytes, err := json.Marshal(consumerRequest)
		if err != nil {
			//TODO error handling
		}

		//prefix with byte length before sending consume request
		byteLen := int32(len(bytes))
		binary.Write(conn, binary.BigEndian, byteLen)

		conn.Write(bytes)

		//will always get some type of response from message broker
		binary.Read(conn, binary.BigEndian, &messageLen)
		buf := make([]byte, messageLen)
		io.ReadFull(conn, buf)

		c.PrintMessages(buf)
	}
}

func (c *Consumer) PrintMessages(buf []byte) {
	var messages [][]byte
	json.Unmarshal(buf, &messages)

	fmt.Println("New messages recieved by broker for processing:")
	for _, msg := range messages {
		fmt.Println(string(msg))
	}
}

func (c *Consumer) CleanUpConsumer(conn net.Conn) {
	conn.Close()
}
