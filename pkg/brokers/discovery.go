package brokers

import (
	"context"
	"fmt"
	"log"
	"maps"
	"net/netip"
	"sync"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Clients maps IP addresses to pod owners and reports lookup success by namespace.
type Clients struct {
	ByIP        map[netip.Addr]string
	ListSuccess map[string]bool
}

// Collect returns broker samples and the client IP owners observed during this poll.
func (s *Source) Collect(ctx context.Context) ([]Sample, Clients, error) {
	brokers, err := s.listPods(ctx, s.cfg.Namespace, s.cfg.Selector)
	if err != nil {
		return nil, Clients{}, fmt.Errorf("list brokers in %s: %w", s.cfg.Namespace, err)
	}

	samples := make([]Sample, len(brokers))
	var workers sync.WaitGroup
	slots := make(chan struct{}, 8)
	for i, pod := range brokers {
		workers.Go(func() {
			samples[i].Broker = ID{Namespace: pod.Namespace, Name: pod.Name, UID: string(pod.UID)}
			select {
			case slots <- struct{}{}:
				defer func() { <-slots }()
				samples[i].Sockets, samples[i].Err = s.readBroker(ctx, pod)
			case <-ctx.Done():
				samples[i].Err = ctx.Err()
			}
		})
	}
	clients := s.discoverClients(ctx, brokers)
	workers.Wait()
	return samples, clients, nil
}

func (s *Source) discoverClients(ctx context.Context, brokers []corev1.Pod) Clients {
	var clientPods []corev1.Pod
	listSuccess := make(map[string]bool, len(s.cfg.ClientNamespaces))
	for _, namespace := range s.cfg.ClientNamespaces {
		pods, err := s.listPods(ctx, namespace, "")
		listSuccess[namespace] = err == nil
		if err != nil {
			log.Printf("list client pods in %s: %v", namespace, err)
			if namespace == s.cfg.Namespace {
				clientPods = append(clientPods, brokers...)
			}
			continue
		}
		clientPods = append(clientPods, pods...)
	}
	return Clients{ByIP: indexPodIPs(clientPods), ListSuccess: listSuccess}
}

func (s *Source) listPods(ctx context.Context, namespace, selector string) ([]corev1.Pod, error) {
	ctx, cancel := context.WithTimeout(ctx, s.cfg.Timeout)
	defer cancel()
	pods, err := s.client.Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, err
	}
	return pods.Items, nil
}

func indexPodIPs(pods []corev1.Pod) map[netip.Addr]string {
	owners := make(map[netip.Addr]string)
	for i := range pods {
		pod := &pods[i]
		name := pod.Namespace + "/" + pod.Name
		for _, podIP := range clientPodIPs(pod) {
			ip, err := netip.ParseAddr(podIP.IP)
			if err != nil {
				continue
			}
			ip = ip.Unmap()
			if owner, found := owners[ip]; found && owner != name {
				// Keep disputed addresses marked until all pods have been seen.
				owners[ip] = ""
				continue
			}
			owners[ip] = name
		}
	}
	maps.DeleteFunc(owners, func(_ netip.Addr, owner string) bool { return owner == "" })
	return owners
}

func clientPodIPs(pod *corev1.Pod) []corev1.PodIP {
	if pod.Spec.HostNetwork || pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
		return nil
	}
	if len(pod.Status.PodIPs) > 0 {
		return pod.Status.PodIPs
	}
	return []corev1.PodIP{{IP: pod.Status.PodIP}}
}
