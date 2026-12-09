package metrics

import (
	"fmt"
	"maps"
	"net/netip"
	"sync/atomic"

	"github.com/dkoshenkov/kafka-metric/pkg/brokers"
)

type connection struct {
	local, remote netip.AddrPort
}

type portHistory struct {
	established           map[connection]struct{}
	appeared, disappeared int64
}

type connectionGroup struct {
	port          uint16
	state, source string
}

// Exporter tracks broker snapshots and serves the latest Prometheus metrics.
type Exporter struct {
	ports            map[uint16]bool
	includeUnknownIP bool
	history          map[brokers.ID]map[uint16]portHistory
	body             atomic.Pointer[string]
}

// New configures the listener ports and source labels for the exporter.
func New(ports map[uint16]bool, includeUnknownIP bool) *Exporter {
	m := &Exporter{
		ports:            maps.Clone(ports),
		includeUnknownIP: includeUnknownIP,
		history:          make(map[brokers.ID]map[uint16]portHistory),
	}
	initial := make(exposition)
	initial.add(discoverySuccess, "", 0)
	m.publish(initial)
	return m
}

// Update publishes one poll. Call it sequentially, in poll order.
// HTTP requests can read the last published snapshot concurrently.
func (m *Exporter) Update(samples []brokers.Sample, clients brokers.Clients, discoveryErr error) {
	output := make(exposition)
	if discoveryErr != nil {
		for _, history := range m.history {
			clearBaseline(history)
		}
		output.add(discoverySuccess, "", 0)
		m.publish(output)
		return
	}

	output.add(discoverySuccess, "", 1)
	output.add(brokersDiscovered, "", int64(len(samples)))
	for namespace, success := range clients.ListSuccess {
		var value int64
		if success {
			value = 1
		}
		output.add(clientPodListSuccess, fmt.Sprintf(`{namespace="%s"}`, escapeLabel.Replace(namespace)), value)
	}
	nextHistory := make(map[brokers.ID]map[uint16]portHistory, len(samples))
	for _, sample := range samples {
		history := m.history[sample.Broker]
		if history == nil {
			history = make(map[uint16]portHistory, len(m.ports))
		}
		nextHistory[sample.Broker] = history
		m.record(output, sample, history, clients.ByIP)
	}
	m.history = nextHistory
	m.publish(output)
}

func clearBaseline(history map[uint16]portHistory) {
	for port, previous := range history {
		previous.established = nil
		history[port] = previous
	}
}

func (m *Exporter) record(output exposition, sample brokers.Sample, history map[uint16]portHistory, peers map[netip.Addr]string) {
	labels := fmt.Sprintf(`{namespace="%s",broker="%s"`, escapeLabel.Replace(sample.Broker.Namespace), escapeLabel.Replace(sample.Broker.Name))
	if sample.Err != nil {
		clearBaseline(history)
		output.add(brokerSuccess, labels+"}", 0)
		return
	}
	output.add(brokerSuccess, labels+"}", 1)

	groups := make(map[connectionGroup]int64)
	established := make(map[uint16]map[connection]struct{}, len(m.ports))
	for port, enabled := range m.ports {
		if enabled {
			established[port] = make(map[connection]struct{})
		}
	}
	for _, s := range sample.Sockets {
		port := s.Local.Port()
		current, enabled := established[port]
		if !enabled {
			continue
		}
		source := m.source(s.Remote.Addr(), peers)
		groups[connectionGroup{port, s.State, source}]++
		if s.State == "ESTABLISHED" {
			current[connection{s.Local, s.Remote}] = struct{}{}
		}
	}
	for port, current := range established {
		if len(current) == 0 {
			groups[connectionGroup{port, "ESTABLISHED", "unknown"}] = 0
		}
		portLabels := fmt.Sprintf(`%s,port="%d"}`, labels, port)
		history[port] = recordPort(output, portLabels, history[port], current)
	}
	for group, count := range groups {
		groupLabels := fmt.Sprintf(`%s,port="%d",state="%s",source="%s"}`, labels, group.port, escapeLabel.Replace(group.state), escapeLabel.Replace(group.source))
		output.add(connectionsMetric, groupLabels, count)
	}
}

func (m *Exporter) source(ip netip.Addr, peers map[netip.Addr]string) string {
	ip = ip.Unmap()
	if name := peers[ip]; name != "" {
		return name
	}
	if m.includeUnknownIP {
		return ip.String()
	}
	return "unknown"
}

func recordPort(output exposition, labels string, previous portHistory, current map[connection]struct{}) portHistory {
	if previous.established != nil {
		var unchanged int
		for socket := range current {
			if _, present := previous.established[socket]; present {
				unchanged++
			}
		}
		output.add(deltaMetric, labels, int64(len(current)-len(previous.established)))
		previous.appeared += int64(len(current) - unchanged)
		previous.disappeared += int64(len(previous.established) - unchanged)
	}
	output.add(appearedMetric, labels, previous.appeared)
	output.add(disappearedMetric, labels, previous.disappeared)
	previous.established = current
	return previous
}
