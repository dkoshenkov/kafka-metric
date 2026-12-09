package internal

import (
	"strings"
	"testing"
	"time"
)

func TestDecodeConfig(t *testing.T) {
	const required = "kafka:\n  namespace: kafka\n  selector: app=kafka\n  ports: [9092, 9094]\n"
	cfg, err := decodeConfig(strings.NewReader(required))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Kafka.Interval != 2*time.Second || cfg.Kube.Timeout != 5*time.Second || cfg.Server.Listen != ":9090" || len(cfg.Kafka.Ports) != 2 || cfg.Kafka.Ports[1] != 9094 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	cfg, err = decodeConfig(strings.NewReader(required + "  interval: 500ms\nkube:\n  client_namespaces: [apps]\n  timeout: 1s\nserver:\n  listen: ':9091'\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Kafka.Interval != 500*time.Millisecond || cfg.Kube.Timeout != time.Second || cfg.Server.Listen != ":9091" || len(cfg.Kube.ClientNamespaces) != 1 || cfg.Kube.ClientNamespaces[0] != "apps" {
		t.Fatalf("unexpected overrides: %+v", cfg)
	}
	for _, invalid := range []string{
		"namespace: kafka\nselector: app=kafka\nports: [9092]\n",
		strings.Replace(required, "9094", "65536", 1),
		strings.Replace(required, "9094", "-1", 1),
		strings.Replace(required, "9094", "0", 1),
		required + "  interval: 0s\n",
		required + "  interval: 2\n",
		required + "  intervl: 3s\n",
		required + "interval: 3s\n",
		required + "kube:\n  intervl: 3s\n",
		required + "  ports: [9092]\n",
		required + "---\ninterval: 3s\n",
	} {
		if _, err := decodeConfig(strings.NewReader(invalid)); err == nil {
			t.Errorf("accepted invalid config %q", invalid)
		}
	}
}
