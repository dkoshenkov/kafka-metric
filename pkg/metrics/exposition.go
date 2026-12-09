package metrics

import (
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
)

const (
	connectionsMetric    = "kafka_tcp_connections"
	deltaMetric          = "kafka_tcp_established_delta"
	appearedMetric       = "kafka_tcp_established_appeared_total"
	disappearedMetric    = "kafka_tcp_established_disappeared_total"
	brokerSuccess        = "kafka_tcp_broker_collection_success"
	discoverySuccess     = "kafka_tcp_discovery_success"
	clientPodListSuccess = "kafka_tcp_client_pod_list_success"
	brokersDiscovered    = "kafka_tcp_brokers_discovered"
)

var metricDefinitions = []struct{ name, kind, help string }{
	{connectionsMetric, "gauge", "TCP sockets on the configured listener ports in the last successful poll."},
	{deltaMetric, "gauge", "Change in ESTABLISHED socket count between consecutive successful polls."},
	{appearedMetric, "counter", "Sockets observed entering ESTABLISHED between consecutive successful polls."},
	{disappearedMetric, "counter", "Sockets observed leaving ESTABLISHED between consecutive successful polls."},
	{brokerSuccess, "gauge", "Whether the latest TCP socket poll for this broker succeeded."},
	{discoverySuccess, "gauge", "Whether the latest broker discovery succeeded."},
	{clientPodListSuccess, "gauge", "Whether listing client pods for source attribution succeeded in this namespace during the latest poll."},
	{brokersDiscovered, "gauge", "Number of matching brokers in the latest successful discovery."},
}

var escapeLabel = strings.NewReplacer("\\", "\\\\", "\"", "\\\"", "\n", "\\n")

func (m *Exporter) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = io.WriteString(w, *m.body.Load())
}

type exposition map[string][]string

func (e exposition) add(metric, labels string, value int64) {
	e[metric] = append(e[metric], labels+" "+strconv.FormatInt(value, 10))
}

func (m *Exporter) publish(output exposition) {
	var body strings.Builder
	for _, metric := range metricDefinitions {
		fmt.Fprintf(&body, "# HELP %s %s\n# TYPE %s %s\n", metric.name, metric.help, metric.name, metric.kind)
		lines := output[metric.name]
		slices.Sort(lines)
		for _, line := range lines {
			fmt.Fprintln(&body, metric.name+line)
		}
	}
	text := body.String()
	m.body.Store(&text)
}
