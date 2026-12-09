package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dkoshenkov/kafka-metric/internal"
	"github.com/dkoshenkov/kafka-metric/pkg/brokers"
	"github.com/dkoshenkov/kafka-metric/pkg/metrics"
)

func Main() {
	path := os.Getenv("KAFKA_METRIC_CONFIG")
	if path == "" {
		path = "deploy/config/kafka-metric.yaml"
	}
	cfg, err := internal.Load(path)
	if err != nil {
		log.Fatal(err)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := RunExporter(ctx, cfg); err != nil {
		log.Fatal(err)
	}
}

func RunExporter(ctx context.Context, cfg internal.Config) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	kubeConfig, err := newKubeRestCobfig(cfg.Kube)
	if err != nil {
		return err
	}
	ports := listenerPortSet(cfg.Kafka.Ports)
	brokerSource, err := brokers.New(kubeConfig, brokers.Config{
		Namespace:        cfg.Kafka.Namespace,
		Selector:         cfg.Kafka.Selector,
		Container:        cfg.Kafka.Container,
		Ports:            ports,
		ClientNamespaces: cfg.Kube.ClientNamespaces,
		Timeout:          cfg.Kube.Timeout,
	})
	if err != nil {
		return err
	}
	brokerMetrics := metrics.New(ports, cfg.Kafka.IncludeUnknownIP)

	go pollBrokers(ctx, brokerSource, brokerMetrics, cfg.Kafka.Interval)

	return serveMetrics(ctx, cfg, brokerMetrics)
}

func serveMetrics(ctx context.Context, cfg internal.Config, brokerMetrics http.Handler) error {
	serverDone, server := startMetricsServer(cfg, brokerMetrics)

	log.Printf("serving /metrics on %s, polling every %s", cfg.Server.Listen, cfg.Kafka.Interval)
	select {
	case err := <-serverDone:
		return err
	case <-ctx.Done():
		shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelShutdown()
		return server.Shutdown(shutdownCtx)
	}
}

func startMetricsServer(cfg internal.Config, brokerMetrics http.Handler) (chan error, *http.Server) {
	serverDone := make(chan error, 1)

	server := newMetricsServer(brokerMetrics, cfg.Server)
	go func() {
		serverDone <- server.ListenAndServe()
	}()
	return serverDone, server
}

func newMetricsServer(brokerMetrics http.Handler, cfg internal.Server) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", brokerMetrics)
	server := &http.Server{
		Addr:              cfg.Listen,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	return server
}

func listenerPortSet(listenerPorts []uint16) map[uint16]bool {
	ports := make(map[uint16]bool, len(listenerPorts))
	for _, port := range listenerPorts {
		ports[port] = true
	}
	return ports
}

func pollBrokers(ctx context.Context, brokerSource *brokers.Source, brokerMetrics *metrics.Exporter, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var lastFailures map[string]string
	for {
		samples, peers, err := brokerSource.Collect(ctx)
		if ctx.Err() != nil {
			return
		}
		brokerMetrics.Update(samples, peers, err)

		failures := make(map[string]string)
		if err != nil {
			failures["broker discovery"] = err.Error()
		}
		for _, sample := range samples {
			if sample.Err != nil {
				broker := sample.Broker.Namespace + "/" + sample.Broker.Name
				failures[broker] = sample.Err.Error()
			}
		}
		for name, failure := range failures {
			if lastFailures[name] != failure {
				log.Printf("collect %s: %s", name, failure)
			}
		}
		lastFailures = failures

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
