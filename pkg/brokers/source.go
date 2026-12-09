package brokers

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/labels"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
)

// Config selects the brokers, TCP ports and client namespaces to inspect.
type Config struct {
	Namespace        string
	Selector         string
	Container        string
	Ports            map[uint16]bool
	ClientNamespaces []string
	Timeout          time.Duration
}

// Source collects TCP snapshots from Kubernetes pods.
type Source struct {
	client         *coreclient.CoreV1Client
	kubeRestConfig *rest.Config
	cfg            Config
}

// New creates a source using the supplied Kubernetes connection settings.
func New(kubeRestConfig *rest.Config, cfg Config) (*Source, error) {
	if strings.TrimSpace(cfg.Namespace) == "" || strings.TrimSpace(cfg.Selector) == "" {
		return nil, fmt.Errorf("broker namespace and label selector are required")
	}
	if _, err := labels.Parse(cfg.Selector); err != nil {
		return nil, fmt.Errorf("parse broker label selector: %w", err)
	}
	client, err := coreclient.NewForConfig(kubeRestConfig)
	if err != nil {
		return nil, fmt.Errorf("create Kubernetes client: %w", err)
	}
	cfg.ClientNamespaces = getNamespaces(cfg.Namespace, cfg.ClientNamespaces)
	cfg.Ports = maps.Clone(cfg.Ports)
	return &Source{
		client:         client,
		kubeRestConfig: kubeRestConfig,
		cfg:            cfg,
	}, nil
}

func getNamespaces(brokerNamespace string, clientNamespaces []string) []string {
	namespaces := []string{brokerNamespace}

	for _, namespace := range clientNamespaces {
		namespace = strings.TrimSpace(namespace)
		if namespace != "" && !slices.Contains(namespaces, namespace) {
			namespaces = append(namespaces, namespace)
		}
	}
	return namespaces
}
