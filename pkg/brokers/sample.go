package brokers

import "github.com/dkoshenkov/kafka-metric/pkg/socketstream"

// ID identifies a particular incarnation of a broker pod.
type ID struct {
	Namespace string
	Name      string
	UID       string
}

// Sample contains the observed sockets or the error for one broker.
type Sample struct {
	Broker  ID
	Sockets []socketstream.Socket
	Err     error
}
