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

## Spot and node disruptions

WebSocket fleets often stay off spot capacity. When EC2 reclaims a spot
instance (two minutes of notice) or Karpenter consolidates a node, every pod
on it is evicted together and all of their clients reconnect at once. With
`spec.nodeDisruption` on, ebb also drains sessions off nodes that are about
to go away, and aims to finish before the node's deadline.

```yaml
spec:
  connectionsPerSecond: 10
  nodeDisruption:
    enabled: true
    sources: [aws-node-termination-handler, karpenter] # cordon is also available
    noticePeriod: 2m          # deadline to assume when the signal has none
    safetyMargin: 15s         # finish this long before the deadline
    maxRateDuringNotice: 100  # ceiling when the rate has to go up (0 = never above connectionsPerSecond)
```

ebb reads the signals off the Node object:

| Source | Signal | Deadline |
|---|---|---|
| `aws-node-termination-handler` | taint `aws-node-termination-handler/spot-itn`, `.../asg-lifecycle-termination` or `.../scheduled-maintenance` (NTH needs `taintNode: true`) | `noticePeriod` after ebb first sees it |
| `karpenter` | taint `karpenter.sh/disrupted` | `karpenter.sh/nodeclaim-termination-timestamp` on the Node if set, otherwise `noticePeriod` |
| `cordon` | `spec.unschedulable` | `noticePeriod` |

Pods on a noticed node leave the Service and drain ahead of any rollout,
whatever their revision, earliest deadline first. Every tick ebb picks the
slowest close rate that still empties each node before its deadline minus
`safetyMargin`. The rate never goes below `connectionsPerSecond` or above
`maxRateDuringNotice`. Whatever is still open at that cut-off is closed in
one go with 1001 and counted in `status.nodeDisruption.deadlinesMissed`. The
status also has `noticesHandled`, `sessionsClosed`, `currentRate` and the
active notices. The `NodeDisruption` condition reads `OnSchedule`,
`Escalated` or `DeadlineAtRisk`. [ADR 3](docs/adr/0003-node-signals-behind-a-source-interface.md)
explains the design.

The Deployment needs the same three changes as for rollouts. The controller
also needs get, list, watch and patch on Nodes, which the kustomize config
and the Helm chart include.

### Spot benchmark

`bench/spot/run.sh` runs on a kind cluster with one control plane and three
workers (`bench/spot/setup.sh`). Six chat replicas sit two per worker, and
Redis stays on a worker that is never interrupted. It opens 2,000 k6 clients
and then does what NTH does on a spot interruption: it taints one or two
workers with `aws-node-termination-handler/spot-itn` and runs `kubectl
drain` on them. 120 seconds later it SIGKILLs every chat process left on
those nodes, standing in for EC2 reclaiming the instance. Three modes:

- `baseline`: the plain app. Evicted pods close every session with 1001 on
  SIGTERM.
- `ebb, nodeDisruption off`: the ebb example at 10 sessions per second,
  with rollout pacing only.
- `ebb`: the same with `nodeDisruption` on, a 15 s safety margin and a
  100/s ceiling. The 10/s policy rate is low on purpose, so that two nodes
  need a higher rate to make the deadline.

`bench/analyze -deadline` counts reconnects, the busiest second, closes
without a close frame (1006), and clean closes before the deadline. The
window runs from 2 s before the notice to 20 s after the deadline.

```sh
bench/spot/setup.sh
NODES=1 bench/spot/run.sh baseline
NODES=1 bench/spot/run.sh ebb
NODES=2 bench/spot/run.sh ebb
```

#### Results

Three runs of each mode, alternating, on 2026-11-30. Each cell is the
median, with the lowest and highest run in brackets.

One node interrupted:

| Metric | baseline | ebb, nodeDisruption off | ebb |
|---|---|---|---|
| Sessions on the node at the notice | 669 (664 to 673) | 661 (649 to 690) | 645 (640 to 658) |
| Peak reconnects in one second | 669 (664 to 673) | 661 (649 to 690) | 14 (12 to 16) |
| Sessions dropped without a close frame | 126 (51 to 138) | 661 (649 to 690) | 0 (0 to 0) |
| Clean closes before the deadline | 669 (664 to 673) | 0 (0 to 0) | 649 (643 to 662) |
| Last clean close after the notice | 0.6 s (0.5 to 1.2) | none | 66.4 s (65.2 to 66.4) |

Two nodes interrupted at the same moment:

| Metric | baseline | ebb |
|---|---|---|
| Sessions on the nodes at the notice | 1,313 (1,313 to 1,361) | 1,321 (1,271 to 1,355) |
| Peak reconnects in one second | 1,464 (1,053 to 1,553) | 20 (16 to 20) |
| Sessions dropped without a close frame | 695 (688 to 697) | 0 (0 to 0) |
| Clean closes before the deadline | 1,553 (1,550 to 1,555) | 1,333 (1,285 to 1,367) |
| Reconnects in the window | 2,245 (2,243 to 2,250) | 1,333 (1,285 to 1,367) |
| Average close rate while draining | n/a | 13.1/s (12.6 to 13.5) |
| Last clean close after the notice | 1.2 s (0.8 to 1.4) | 102.2 s (102.2 to 102.6) |

Setup: commit `01a9152`, kind v0.33.0 with Kubernetes v1.37.0, k6 v2.4.0, on
an Apple M5 laptop with 10 CPUs and 16 GB RAM, Docker VM with 10 CPUs and
7.7 GB. Another single-node kind cluster was running on the same Docker VM.

With ebb, every session on the interrupted nodes ended with a clean 1001
before the deadline, in all six runs, and `deadlinesMissed` stayed at 0.
With one node, the 10/s policy rate was enough to finish in time (about
650 sessions in 103 s needs about 6.3/s), so ebb did not raise it and the
node was empty after 66 s. With two nodes, about 1,320 sessions in 103 s
needs about 12.8/s. ebb raised the rate to 12.6 to 13.5/s on average and
the last session left 102 s after the notice, 3 s before the cut-off. The
busiest second runs above the average close rate, as in the rollout
benchmark.

In baseline, every session on the node closed with 1001 within about a
second of the eviction, so the busiest second carried the whole node. The
drops came about 10 s later: clients that reconnected to an evicted pod
while it was still listening were cut off when the app exited at the end of
its 10 s shutdown grace. With two nodes, some clients moved from the first
interrupted node to the second and had to move again. That is why there were
more clean closes than sessions at the notice.

Without `nodeDisruption`, ebb does worse than the plain app. The evicted pods
are from the current revision, so rollout pacing does not touch them, and
the preStop hook keeps them running until the instance goes. Every session
on the node was dropped at the deadline. Turn `nodeDisruption` on if pods
with the ebb preStop hook run on spot.

Clean closes with ebb can be a few above the count at the notice. Those are
clients that connected in the second before ebb took the pod out of the
Service.

How this differs from a real reclaim: no NTH or
`aws/amazon-ec2-metadata-mock` runs in the cluster, so the script sets the
taint NTH would set. At the deadline a real instance disappears and its TCP
connections go quiet, so clients notice later, through pings or timeouts,
than the immediate 1006 measured here.

#### Cost model (modelled, not measured)

This section is arithmetic on published prices, not something the benchmark
measured. Instance: m7g.xlarge (4 vCPU, 16 GiB), Linux, eu-west-1.

| Input | Value | Source |
|---|---|---|
| On-demand price | $0.1819 per hour | AWS price list for EC2 on-demand in EU (Ireland), publication date 2026-11-24, fetched 2026-11-30 |
| Spot saving over on-demand | 49% | [Spot Instance Advisor](https://aws.amazon.com/ec2/spot/instance-advisor/) data, last updated 2026-03-20, fetched 2026-11-30 |
| Spot price used | $0.0928 per hour | on-demand × (1 − 0.49) |
| Interruption frequency | under 5% per month | Spot Instance Advisor, same data |

The feed behind the [Spot pricing page](https://aws.amazon.com/ec2/spot/pricing/)
listed m7g.xlarge in eu-west-1 at $0.0758 per hour, but that file was last
modified on 2024-05-13. The model uses the newer Advisor saving instead.

For a fleet of 20 nodes running all month (730 hours):

| Fleet | Monthly cost |
|---|---|
| 20 on-demand | $2,655.74 |
| 5 on-demand + 15 spot | $1,680.10 |
| Difference | $975.64 (36.7%) |

At an interruption frequency under 5% per month, 15 spot nodes see fewer
than one interruption a month on average. Each interruption moves the
sessions on one node. In the one-node benchmark above, that cost the plain
app a busiest second of about 670 reconnects and about 130 dropped sessions,
and cost ebb a busiest second of 14 reconnects with none dropped. Spot
prices move, and the Advisor saving is an average over the previous month.
Rerun the numbers with current prices before deciding.

#### Limits

- ebb reads only Node objects. NTH must run with `taintNode: true`, or use
  the `cordon` source. ebb does not read the EC2 metadata service or the
  interruption queue itself, so if NTH sees the notice late, ebb's deadline
  is late too. Keep `safetyMargin` above NTH's polling interval.
- The Karpenter deadline is read from the Node. A timestamp that is only on
  the NodeClaim is not read, and `noticePeriod` applies.
- If every policy with `nodeDisruption` is deleted while a node has a
  notice, the `ebb.umer.dev/notice-seen` annotation stays on the Node until
  a policy sees it again.
- The benchmark runs on one laptop with kind, sets the taints from a script
  and kills the app processes to stand in for the reclaim.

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
