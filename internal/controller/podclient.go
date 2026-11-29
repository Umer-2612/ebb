package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	ebbv1alpha1 "github.com/Umer-2612/ebb/api/v1alpha1"
)

const (
	defaultEndpointPort = 9901
	defaultEndpointPath = "/ebb"
	podCallTimeout      = 3 * time.Second
	maxResponseBytes    = 64 << 10
)

// PodClient talks to the ebb SDK endpoints running inside a pod.
type PodClient interface {
	// Connections returns how many sessions the pod holds.
	Connections(ctx context.Context, pod *corev1.Pod, ep ebbv1alpha1.DrainEndpoint) (int, error)
	// Drain asks the pod to close up to n sessions and returns how many it closed.
	Drain(ctx context.Context, pod *corev1.Pod, ep ebbv1alpha1.DrainEndpoint, n int) (int, error)
}

// HTTPPodClient calls pods directly on their pod IP.
type HTTPPodClient struct {
	HTTP *http.Client
}

// NewHTTPPodClient returns a client with a short per-call timeout.
func NewHTTPPodClient() *HTTPPodClient {
	return &HTTPPodClient{HTTP: &http.Client{Timeout: podCallTimeout}}
}

// Connections implements PodClient.
func (c *HTTPPodClient) Connections(ctx context.Context, pod *corev1.Pod, ep ebbv1alpha1.DrainEndpoint) (int, error) {
	var body struct {
		Connections int `json:"connections"`
	}
	if err := c.call(ctx, http.MethodGet, pod, ep, "/status", &body); err != nil {
		return 0, err
	}
	return body.Connections, nil
}

// Drain implements PodClient.
func (c *HTTPPodClient) Drain(ctx context.Context, pod *corev1.Pod, ep ebbv1alpha1.DrainEndpoint, n int) (int, error) {
	var body struct {
		Closed int `json:"closed"`
	}
	if err := c.call(ctx, http.MethodPost, pod, ep, "/drain?count="+strconv.Itoa(n), &body); err != nil {
		return 0, err
	}
	return body.Closed, nil
}

func (c *HTTPPodClient) call(ctx context.Context, method string, pod *corev1.Pod, ep ebbv1alpha1.DrainEndpoint, suffix string, out any) error {
	base, err := endpointURL(pod, ep)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, method, base+suffix, nil)
	if err != nil {
		return fmt.Errorf("build request for pod %s: %w", pod.Name, err)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return fmt.Errorf("call pod %s: %w", pod.Name, err)
	}
	defer func() { _ = resp.Body.Close() }()

	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return fmt.Errorf("read response from pod %s: %w", pod.Name, err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("pod %s answered %d: %s", pod.Name, resp.StatusCode, strings.TrimSpace(string(data)))
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("decode response from pod %s: %w", pod.Name, err)
	}
	return nil
}

func endpointURL(pod *corev1.Pod, ep ebbv1alpha1.DrainEndpoint) (string, error) {
	if pod.Status.PodIP == "" {
		return "", errors.New("pod " + pod.Name + " has no IP yet")
	}
	port := ep.Port
	if port == 0 {
		port = defaultEndpointPort
	}
	path := strings.TrimSuffix(ep.Path, "/")
	if path == "" {
		path = defaultEndpointPath
	}
	host := net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(int(port)))
	return "http://" + host + path, nil
}
