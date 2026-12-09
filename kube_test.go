package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/dkoshenkov/kafka-metric/pkg/brokers"
	"github.com/dkoshenkov/kafka-metric/pkg/metrics"
	"k8s.io/client-go/rest"
)

type kubeTestTransport func(*http.Request) (*http.Response, error)

func (transport kubeTestTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	return transport(request)
}

func TestKubeDiscoveryAndAttribution(t *testing.T) {
	const brokerPod = `{"metadata":{"namespace":"kafka","name":"broker-0","uid":"broker-uid"},"spec":{"hostNetwork":true},"status":{"phase":"Running","podIP":"10.0.0.5"}}`
	const firstClient = `{"metadata":{"namespace":"apps","name":"client-0"},"status":{"podIPs":[{"ip":"10.0.0.3"},{"ip":"fd00::4"}]}}`
	const secondClient = `{"metadata":{"namespace":"apps","name":"client-1"},"status":{"podIP":"::ffff:10.0.0.3"}}`
	var appsForbidden bool
	config := &rest.Config{
		Host: "https://kube.test",
		Transport: kubeTestTransport(func(request *http.Request) (*http.Response, error) {
			var items string
			switch {
			case request.URL.Path == "/api/v1/namespaces/kafka/pods":
				selector := request.URL.Query().Get("labelSelector")
				if selector == "app=kafka" {
					items = brokerPod
				} else if selector != "" {
					return nil, fmt.Errorf("unexpected label selector %q", selector)
				}
			case request.URL.Path == "/api/v1/namespaces/apps/pods":
				if appsForbidden {
					return &http.Response{StatusCode: http.StatusForbidden, Body: http.NoBody}, nil
				}
				items = firstClient + "," + secondClient
			default:
				return nil, fmt.Errorf("unexpected Kubernetes request %s", request.URL)
			}
			body := `{"apiVersion":"v1","kind":"PodList","items":[` + items + `]}`
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/json"}},
				Body:       io.NopCloser(strings.NewReader(body)),
			}, nil
		}),
	}
	ports := map[uint16]bool{9092: true}
	source, err := brokers.New(config, brokers.Config{Namespace: "kafka", Selector: "app=kafka", ClientNamespaces: []string{"apps"}, Ports: ports, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	m := metrics.New(ports, false)
	for _, status := range []int{1, 0, 1} {
		appsForbidden = status == 0
		samples, clients, err := source.Collect(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(samples) != 1 || samples[0].Broker.UID != "broker-uid" || samples[0].Err == nil ||
			!strings.Contains(samples[0].Err.Error(), "hostNetwork") {
			t.Fatalf("want one unsupported hostNetwork broker with its UID, got %+v", samples)
		}
		if len(clients.ByIP) != status || (status == 1 && clients.ByIP[netip.MustParseAddr("fd00::4")] != "apps/client-0") {
			t.Fatalf("unexpected client attribution for apps status %d: %v", status, clients.ByIP)
		}
		m.Update(samples, clients, err)
		w := httptest.NewRecorder()
		m.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		for _, line := range []string{
			fmt.Sprintf(`kafka_tcp_client_pod_list_success{namespace="apps"} %d`, status),
			`kafka_tcp_client_pod_list_success{namespace="kafka"} 1`,
			`kafka_tcp_discovery_success 1`,
		} {
			if !strings.Contains(w.Body.String(), "\n"+line+"\n") {
				t.Fatalf("missing metric %q in:\n%s", line, w.Body)
			}
		}
	}
}
