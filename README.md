# ebb

A Kubernetes controller that drains long-lived WebSocket sessions at a steady
pace during a Deployment rollout, so clients move to new pods a few at a time
instead of all reconnecting at once.

## The problem

A rolling update replaces pods one at a time, but every session on an old pod
ends when that pod gets SIGTERM. With a few thousand WebSocket clients per
pod, each pod replacement sends all of its clients back through the load
balancer in the same second, and the new pods take the whole spike. Clients
whose server exits before it sends a close frame see an abrupt drop (close
code 1006) instead of a clean 1001.

## How it works

You create a `DrainPolicy` that selects the Deployment's pods and sets a close
rate. During a rollout the controller:

1. Splits the pods into current and old by `pod-template-hash`, using the
   ReplicaSet with the highest Deployment revision as current.
2. Waits until at least one new pod is ready, then sets ebb's readiness gate
   (`ebb.umer.dev/accepting-connections`) to False on old pods so they leave
   the Service endpoints and get no new sessions.
3. Reads each old pod's open session count from the SDK endpoint and sets
   `controller.kubernetes.io/pod-deletion-cost` to that count, so the
   ReplicaSet removes the emptiest pods first.
4. Every tick takes a budget from one token bucket per policy and splits it
   across old pods, calling `POST /ebb/drain?count=N` on each. The app closes
   its oldest N sessions with code 1001 and the clients reconnect to new pods.
5. Holds terminating pods open with a preStop hook on `GET /ebb/wait`, which
   returns once the pod has no sessions left.

A pod still draining at `drainDeadline` has its remaining sessions closed in
one go. If the controller is down, the SDK's wait timeout ends the preStop
hook and the pod exits normally.

The design decisions are written up in [docs/adr](docs/adr):
[why a preStop hook and not a finalizer](docs/adr/0001-hold-termination-with-prestop.md)
and [why the rate is paced centrally](docs/adr/0002-pace-centrally-in-the-controller.md).

## Quickstart on kind

Needs Docker, kind, kubectl and Go.

```sh
kind create cluster --name ebb --config hack/kind-config.yaml
make kind-load        # build the controller and chat example images, load them into kind
make deploy           # install the CRD and the controller into ebb-system
kubectl apply -k examples/chat/deploy/ebb
kubectl rollout restart deploy/chat
kubectl get drainpolicy chat -w
```

The chat app listens on `ws://localhost:30080/ws`. `kubectl get dp` shows the
rate, how many pods are draining and how many sessions they still hold.

There is also a Helm chart in [charts/ebb](charts/ebb):

```sh
helm install ebb charts/ebb -n ebb-system --create-namespace
```

## DrainPolicy

```yaml
apiVersion: ebb.umer.dev/v1alpha1
kind: DrainPolicy
metadata:
  name: chat
spec:
  selector:
    matchLabels:
      app: chat
  connectionsPerSecond: 50   # total close rate across all old pods
  jitterPercent: 20          # randomly widen or narrow each batch
  maxSessionsPerNewPod: 2000 # stop closing once every new pod holds this many (0 = no cap)
  drainDeadline: 5m          # close what is left after this long
  endpoint:
    port: 9901
    path: /ebb
  # Optional: pause draining while a Prometheus query is above a threshold.
  # slo:
  #   prometheusURL: http://prometheus.monitoring:9090
  #   query: sum(rate(http_requests_total{app="chat",code=~"5.."}[1m])) / sum(rate(http_requests_total{app="chat"}[1m]))
  #   threshold: "0.02"
```

The selector must match the pods of one Deployment. If the SLO query fails,
ebb treats that as a breach and pauses. Status reports `drainingPods`,
`remainingConnections`, `closedConnections` and the `Ready`, `Draining` and
`Paused` conditions.

The target Deployment needs three changes, shown in
[examples/chat/deploy/ebb](examples/chat/deploy/ebb/kustomization.yaml):

```yaml
spec:
  template:
    spec:
      readinessGates:
        - conditionType: ebb.umer.dev/accepting-connections
      terminationGracePeriodSeconds: 330   # above drainDeadline
      containers:
        - name: chat
          lifecycle:
            preStop:
              httpGet:
                path: /ebb/wait
                port: 9901
```

## Go SDK

`github.com/Umer-2612/ebb/sdk/go` has no dependency on a WebSocket library.
Register each connection with a function that closes it, and serve the
endpoints on an internal port:

```go
drainer := ebb.New(ebb.WithWaitTimeout(5 * time.Minute))

// In the WebSocket handler:
release := drainer.Track(func() {
	_ = conn.Close(websocket.StatusGoingAway, "server draining")
})
defer release()

// On the admin port:
admin := &http.Server{Addr: ":9901", Handler: drainer.Handler(ebb.DefaultPath)}
```

`Handler` serves `GET /ebb/status`, `POST /ebb/drain?count=N` and
`GET /ebb/wait`. [examples/chat](examples/chat) is a full server using it.

The controller calls each pod's SDK port directly, so NetworkPolicies must
allow traffic from the `ebb-system` namespace to that port.

## Benchmark

`bench/run.sh` deploys the chat example with three replicas, opens 2,000
WebSocket clients with k6, restarts the Deployment and waits until every old
pod is gone. Clients reconnect as soon as a session closes, after a random 0
to 250 ms. It runs the same app in two modes:

- `baseline`: plain RollingUpdate (`maxSurge: 1`, `maxUnavailable: 0`). The
  app closes every session with 1001 on SIGTERM.
- `ebb`: the same app with the readiness gate, preStop hook and a
  `DrainPolicy` at 50 sessions per second with 20% jitter.

`bench/analyze` counts reconnects, the busiest second, close codes, and the
most sessions one pod held, from just before the rollout until 15 s after it.

```sh
CLIENTS=2000 bench/run.sh baseline
CLIENTS=2000 bench/run.sh ebb
```

### Results

Three runs of each mode, alternating, on 2026-11-30. Each cell is the
median, with the lowest and highest run in brackets.

| Metric | baseline | ebb |
|---|---|---|
| Reconnects during the rollout | 3,685 (3,655 to 3,689) | 2,042 (2,037 to 2,045) |
| Peak reconnects in one second | 1,175 (1,063 to 1,213) | 95 (64 to 97) |
| Abrupt closes (1006) | 922 (875 to 939) | 0 (0 to 0) |
| Most sessions on one pod | 701 (676 to 710) | 683 (681 to 704) |
| Rollout time | 15 s (15 to 15) | 44 s (43 to 44) |

Setup: commit `b91e161` (includes the closed-session counter fix from #12),
single-node kind v0.33.0 cluster with Kubernetes v1.37.0, k6 v2.4.0, on an
Apple M5 laptop with 10 CPUs and 16 GB RAM, Docker VM with 10 CPUs and
7.7 GB. Another single-node kind cluster was running on the same Docker VM
during the runs.

With ebb, every session ended with a clean 1001 and the busiest second
dropped from over a thousand reconnects to under a hundred. The rollout took
about three times as long. In baseline, about a quarter of closes were 1006,
meaning the client never got a close frame, and there were about 1.8
reconnects per client: a client that lands on an old pod gets moved again
when that pod goes.

The busiest second with ebb is still above the configured 50 per second,
even allowing for 20% jitter. Why has not been tracked down yet.

## Compared with Flagger and Argo Rollouts

Flagger and Argo Rollouts decide when to move traffic to a new version and
when to roll back, based on metrics. They shift new requests between
versions. Sessions that are already open on old pods still end when those
pods are terminated, so a canary step that removes old pods still sends their
clients back at once. ebb only paces how existing sessions leave old pods.
It works on plain Deployments, so it does not cover Argo Rollouts' own
`Rollout` objects.

## Limits

- Go SDK only. Apps in other languages need to serve the three endpoints
  themselves.
- One Deployment per policy, and only Deployments.
- Pacer state is in memory. A controller restart can release up to one
  second of budget early.
- A long `terminationGracePeriodSeconds` also slows node drains and
  evictions for these pods.
- The benchmark is a single-node kind cluster on a laptop, not a production
  load test.

## Releases and verifying images

Version tags publish the manager binaries with SBOMs to
[GitHub Releases](https://github.com/Umer-2612/ebb/releases), and the
controller and chat images for linux/amd64 and linux/arm64 to GHCR with an
SBOM and provenance attestation:

```sh
docker pull ghcr.io/umer-2612/ebb:0.1.0
docker pull ghcr.io/umer-2612/ebb-chat:0.1.0
```

Images are signed with cosign keyless signing from the release workflow. To
verify:

```sh
cosign verify ghcr.io/umer-2612/ebb:0.1.0 \
  --certificate-identity-regexp '^https://github.com/Umer-2612/ebb/\.github/workflows/release\.yml@refs/tags/v' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

## Development

```sh
make lint    # golangci-lint on every module
make test    # unit and envtest suites
make e2e     # kind rollout test
```

## License

Apache 2.0. See [LICENSE](LICENSE).
