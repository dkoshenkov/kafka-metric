package metrics

import (
	"errors"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"

	"github.com/dkoshenkov/kafka-metric/pkg/brokers"
	"github.com/dkoshenkov/kafka-metric/pkg/socketstream"
)

func TestMetricsSnapshots(t *testing.T) {
	const (
		brokerLabels = `{namespace="kafka",broker="kafka-0"}`
		portLabels   = `{namespace="kafka",broker="kafka-0",port="9092"}`
		clientLabels = `{namespace="kafka",broker="kafka-0",port="9092",state="ESTABLISHED",source="apps/orders"}`
	)
	m := New(map[uint16]bool{9092: true, 9093: true}, false)
	scrape := func(want, absent []string) {
		t.Helper()
		w := httptest.NewRecorder()
		m.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		if got := w.Header().Get("Content-Type"); got != "text/plain; version=0.0.4; charset=utf-8" {
			t.Errorf("Content-Type = %q", got)
		}
		body := "\n" + w.Body.String()
		for _, line := range want {
			if !strings.Contains(body, "\n"+line+"\n") {
				t.Errorf("missing metric %q in:\n%s", line, body)
			}
		}
		for _, prefix := range absent {
			if strings.Contains(body, "\n"+prefix) {
				t.Errorf("unexpected metric prefix %q in:\n%s", prefix, body)
			}
		}
	}

	broker := brokers.ID{Namespace: "kafka", Name: "kafka-0", UID: "old"}
	first := socketstream.Socket{
		Local:  netip.MustParseAddrPort("10.0.0.2:9092"),
		Remote: netip.MustParseAddrPort("10.0.0.3:41000"),
		State:  "ESTABLISHED",
	}
	second := first
	second.Remote = netip.MustParseAddrPort("10.0.0.3:41001")
	peers := brokers.Clients{
		ByIP:        map[netip.Addr]string{first.Remote.Addr(): "apps/orders"},
		ListSuccess: map[string]bool{"apps": true},
	}
	apply := func(sockets ...socketstream.Socket) {
		m.Update([]brokers.Sample{{Broker: broker, Sockets: sockets}}, peers, nil)
	}

	scrape([]string{discoverySuccess + " 0"}, []string{connectionsMetric + "{", clientPodListSuccess + "{"})
	apply(first)
	scrape([]string{
		discoverySuccess + " 1",
		brokerSuccess + brokerLabels + " 1",
		connectionsMetric + clientLabels + " 1",
		connectionsMetric + `{namespace="kafka",broker="kafka-0",port="9093",state="ESTABLISHED",source="unknown"} 0`,
		appearedMetric + portLabels + " 0",
	}, []string{deltaMetric + "{"})

	apply(second)
	scrape([]string{
		"# TYPE " + appearedMetric + " counter",
		connectionsMetric + clientLabels + " 1",
		deltaMetric + portLabels + " 0",
		appearedMetric + portLabels + " 1",
		disappearedMetric + portLabels + " 1",
	}, nil)

	second.State = "CLOSE_WAIT"
	apply(second)
	scrape([]string{
		connectionsMetric + `{namespace="kafka",broker="kafka-0",port="9092",state="CLOSE_WAIT",source="apps/orders"} 1`,
		deltaMetric + portLabels + " -1",
		disappearedMetric + portLabels + " 2",
	}, nil)

	failure := errors.New("unavailable")
	m.Update([]brokers.Sample{{Broker: broker, Err: failure}}, peers, nil)
	scrape([]string{brokerSuccess + brokerLabels + " 0"}, []string{connectionsMetric + "{", deltaMetric + "{"})

	apply(first)
	scrape([]string{appearedMetric + portLabels + " 1"}, []string{deltaMetric + "{"})
	m.Update(nil, brokers.Clients{}, failure)
	scrape([]string{discoverySuccess + " 0"}, []string{connectionsMetric + "{", brokerSuccess + "{", clientPodListSuccess + "{"})
	apply(first)
	scrape([]string{disappearedMetric + portLabels + " 2"}, []string{deltaMetric + "{"})

	broker.UID = "new"
	apply(first)
	scrape([]string{appearedMetric + portLabels + " 0"}, []string{deltaMetric + "{"})
	m.Update(nil, brokers.Clients{}, nil)
	scrape([]string{brokersDiscovered + " 0"}, []string{connectionsMetric + "{", brokerSuccess + "{"})
}
