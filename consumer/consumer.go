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
	Conn   net.Conn
	ID     string
	Offset int32
}

func main() {
	c := Consumer{ID: "Consumer1"}
	c.Start()
}

func (c *Consumer) Start() {
	conn, err := net.Dial("tcp", ":8080")
	if err != nil {
		slog.Error("ERROR connecting to broker server", "err", err)
	}

	c.Conn = conn
	slog.Info("new consumer has connected to message broker")
	defer func() {
		if v := recover(); v != nil {
			c.CleanUpConsumer(conn)
		}
	}()

	c.DeclareConsumer()
	//time.Sleep(1 * time.Second)

	c.SendConsumerRequest(conn)
}

func (c *Consumer) DeclareConsumer() {
	regRequest := models.RegisterRequest{ClientType: models.Consumer, Payload: c.ID}
	bytes, err := json.Marshal(regRequest)
	if err != nil {
		slog.Error("ERROR marshalling registration request", "err", err)
	}

	binary.Write(c.Conn, binary.BigEndian, int32(len(bytes)))
	c.Conn.Write(bytes)

	c.RecieveConsumerOffset()
}

func (c *Consumer) RecieveConsumerOffset() {
	var consumerOffset int32
	err := binary.Read(c.Conn, binary.BigEndian, &consumerOffset)
	if err != nil {
		slog.Error("ERROR recieving consumer offset from message broker", "err", err)
	}

	c.Offset = consumerOffset
	slog.Info("Current Consumer offset", "offset", consumerOffset)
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
		consumerRequest := models.BrokerRequest{RequestType: models.Consume, ConsumerID: c.ID, Payload: b}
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

		var consumeResp models.ConsumeResponse
		json.Unmarshal(buf, &consumeResp)

		c.ProcessMessages(consumeResp.Messages)
		c.CommitOffset(consumeResp.LastMessageOffset + 1)
	}
}

func (c *Consumer) ProcessMessages(messages [][]byte) {
	fmt.Println("New messages recieved by broker for processing:")
	for _, msg := range messages {
		fmt.Println(string(msg))
	}
}

func (c *Consumer) CommitOffset(offset int32) {
	binary.Write(c.Conn, binary.BigEndian, offset)
}

func (c *Consumer) CleanUpConsumer(conn net.Conn) {
	conn.Close()
}
