package brokers

import (
	"context"
	"fmt"
	"net/http"

	"github.com/dkoshenkov/kafka-metric/pkg/socketstream"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/streaming/pkg/httpstream"
)

const readTCP = `cat /proc/net/tcp || exit $?
if [ -e /proc/net/tcp6 ]; then
	cat /proc/net/tcp6
fi`

func (s *Source) readBroker(parent context.Context, pod corev1.Pod) ([]socketstream.Socket, error) {
	executor, err := s.tcpExecutor(&pod)
	if err != nil {
		return nil, err
	}

	execCtx, cancelExec := context.WithTimeout(parent, s.cfg.Timeout)
	sockets, err := socketstream.Read(execCtx, executor, s.cfg.Ports)
	cancelExec()
	if err != nil {
		return nil, err
	}

	// Exec addresses a pod by name. Check the UID before accepting the snapshot.
	verifyCtx, cancelVerify := context.WithTimeout(parent, s.cfg.Timeout)
	defer cancelVerify()
	current, err := s.client.Pods(pod.Namespace).Get(verifyCtx, pod.Name, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("verify pod UID after exec: %w", err)
	}
	if current.UID != pod.UID {
		return nil, fmt.Errorf("pod was replaced during collection")
	}
	return sockets, nil
}

func tcpExecOptions(pod *corev1.Pod, container string) (*corev1.PodExecOptions, error) {
	if pod.Spec.HostNetwork {
		return nil, fmt.Errorf("hostNetwork pod shares the node network namespace")
	}
	if pod.Status.Phase != corev1.PodRunning {
		return nil, fmt.Errorf("pod phase is %q", pod.Status.Phase)
	}
	if container == "" {
		container = pod.Annotations["kubectl.kubernetes.io/default-container"]
	}
	if container == "" && len(pod.Spec.Containers) > 0 {
		container = pod.Spec.Containers[0].Name
	}

	return &corev1.PodExecOptions{
		Container: container,
		Command:   []string{"sh", "-c", readTCP},
		Stdout:    true,
		Stderr:    true,
	}, nil
}

func (s *Source) tcpExecutor(pod *corev1.Pod) (remotecommand.Executor, error) {
	options, err := tcpExecOptions(pod, s.cfg.Container)
	if err != nil {
		return nil, err
	}
	url := s.client.
		RESTClient().
		Post().
		Namespace(pod.Namespace).
		Resource("pods").
		Name(pod.Name).
		SubResource("exec").
		VersionedParams(options, scheme.ParameterCodec).
		URL()
	websocket, err := remotecommand.NewWebSocketExecutor(s.kubeRestConfig, http.MethodGet, url.String())
	if err != nil {
		return nil, err
	}
	spdy, err := remotecommand.NewSPDYExecutor(s.kubeRestConfig, http.MethodPost, url)
	if err != nil {
		return nil, err
	}
	return remotecommand.NewFallbackExecutor(websocket, spdy, func(err error) bool {
		return httpstream.IsUpgradeFailure(err) || httpstream.IsHTTPSProxyError(err)
	})
}
