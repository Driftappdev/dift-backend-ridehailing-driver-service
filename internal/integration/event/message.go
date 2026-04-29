package event

import "time"

type Message struct {
	Topic string
	Key   []byte
	Value []byte
	Time  time.Time
}

