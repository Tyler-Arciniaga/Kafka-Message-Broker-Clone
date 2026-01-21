package models

type RequestType int

const (
	Produce RequestType = iota
	Consume
)

type BrokerRequest struct {
	RequestType RequestType `json:"RequestType"`
	ConsumerID  string      `json:"ConsumerName"`
	Payload     []byte      `json:"Payload"` //depending on request type this will either be an entire message (Produce) or message offset (consume)
}

type ConsumeResponse struct {
	Messages          [][]byte `json:"Messages"`
	LastMessageOffset int32    `json:"LastMessageOffset"`
}

type ConsumerOffsetPair struct {
	ConsumerID string `json:"ConsumerID"`
	Offset     int32  `json:"Offset"`
}
