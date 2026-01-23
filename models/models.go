package models

type RequestType int

const (
	Produce RequestType = iota
	Consume
	Register
)

type ClientType int

const (
	Consumer ClientType = iota
	Producer
	Follower
)

type BrokerRequest struct {
	RequestType RequestType `json:"RequestType"`
	ConsumerID  string      `json:"ConsumerName"`
	Payload     []byte      `json:"Payload"` //depending on request type this will either be an entire message (Produce) or message offset (consume)
}

type RegisterRequest struct {
	ClientType ClientType `json:"ClientType"`
	Payload    any        `json:"Payload"`
}

type ConsumeResponse struct {
	Messages          [][]byte `json:"Messages"`
	LastMessageOffset int32    `json:"LastMessageOffset"`
}

type ConsumerOffsetPair struct {
	ConsumerID string `json:"ConsumerID"`
	Offset     int32  `json:"Offset"`
}
