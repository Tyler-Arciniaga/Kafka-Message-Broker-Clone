package models

type RequestType int

const (
	Produce RequestType = iota
	Consume
)

type BrokerRequest struct {
	RequestType RequestType `json:"RequestType"`
	Payload     []byte      `json:"Payload"` //depending on request type this will either be an entire message (Produce) or message offset (consume)
}
