package main

import (
	"fmt"

	"github.com/dkoshenkov/kafka-metric/internal"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

func newKubeRestCobfig(kube internal.Kube) (*rest.Config, error) {
	loading := clientcmd.NewDefaultClientConfigLoadingRules()
	loading.ExplicitPath = kube.Kubeconfig
	overrides := &clientcmd.ConfigOverrides{CurrentContext: kube.Context}
	restConfig, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loading, overrides).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("load Kubernetes config: %w", err)
	}
	// Each broker requires a follow-up GET to verify its UID every poll.
	restConfig.QPS, restConfig.Burst = 20, 40
	return restConfig, nil
}
