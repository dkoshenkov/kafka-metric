package internal

import (
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/goccy/go-yaml"
)

type Config struct {
	Kafka  Kafka  `yaml:"kafka"`
	Kube   Kube   `yaml:"kube"`
	Server Server `yaml:"server"`
}

type Kafka struct {
	Namespace        string        `yaml:"namespace"`
	Selector         string        `yaml:"selector"`
	Ports            []uint16      `yaml:"ports"`
	Container        string        `yaml:"container"`
	IncludeUnknownIP bool          `yaml:"include_unknown_ip"`
	Interval         time.Duration `yaml:"interval"`
}

type Kube struct {
	ClientNamespaces []string      `yaml:"client_namespaces"`
	Timeout          time.Duration `yaml:"timeout"`
	Kubeconfig       string        `yaml:"kubeconfig"`
	Context          string        `yaml:"context"`
}

type Server struct {
	Listen string `yaml:"listen"`
}

func Load(path string) (Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return Config{}, fmt.Errorf("open config: %w", err)
	}
	defer file.Close()
	cfg, err := decodeConfig(file)
	if err != nil {
		return Config{}, fmt.Errorf("config %s: %w", path, err)
	}
	return cfg, nil
}

func decodeConfig(reader io.Reader) (Config, error) {
	cfg := Config{
		Kafka:  Kafka{Interval: 2 * time.Second},
		Kube:   Kube{Timeout: 5 * time.Second},
		Server: Server{Listen: ":9090"},
	}
	decoder := yaml.NewDecoder(reader, yaml.Strict())
	if err := decoder.Decode(&cfg); err != nil {
		return Config{}, err
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			return Config{}, err
		}
		return Config{}, errors.New("expected a single YAML document")
	}

	cfg.Kafka.Namespace = strings.TrimSpace(cfg.Kafka.Namespace)
	cfg.Kafka.Selector = strings.TrimSpace(cfg.Kafka.Selector)
	if cfg.Kafka.Namespace == "" || cfg.Kafka.Selector == "" || len(cfg.Kafka.Ports) == 0 {
		return Config{}, errors.New("kafka.namespace, kafka.selector and kafka.ports are required")
	}
	if cfg.Kafka.Interval <= 0 || cfg.Kube.Timeout <= 0 || strings.TrimSpace(cfg.Server.Listen) == "" {
		return Config{}, errors.New("kafka.interval and kube.timeout must be positive and server.listen must be nonempty")
	}
	if slices.Contains(cfg.Kafka.Ports, 0) {
		return Config{}, errors.New("kafka.ports must be in the range 1–65535")
	}
	return cfg, nil
}
