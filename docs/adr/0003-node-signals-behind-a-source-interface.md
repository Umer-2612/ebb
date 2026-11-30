# 3. Read node disruption signals through a Source interface

Status: accepted (v1alpha1)

## Context

A spot reclaim gives two minutes of notice. Karpenter consolidation and
expiry give whatever the NodePool's `terminationGracePeriod` allows. Either
way the pods on the node get evicted, and with a WebSocket app every
session on them reconnects at once. That is the same storm ebb already
paces during rollouts, except this one comes with a hard deadline.

Each tool announces the deadline differently:

- aws-node-termination-handler (NTH) adds a taint per event type
  (`aws-node-termination-handler/spot-itn`, `.../asg-lifecycle-termination`,
  `.../scheduled-maintenance`) with the event ID as the value, cordons the
  node and evicts its pods. The taints carry no time.
- Karpenter adds `karpenter.sh/disrupted:NoSchedule` before it evicts.
  When the NodeClaim has a `terminationGracePeriod`, the RFC3339 deadline is
  in `karpenter.sh/nodeclaim-termination-timestamp`.
- `kubectl drain` and most other tools only cordon.

ebb could also read the EC2 metadata endpoint or the EventBridge queue
directly. That would need AWS credentials or a DaemonSet on every node, and
NTH or Karpenter is already doing that work in most clusters that run spot.

## Decision

ebb reads disruption signals off Node objects only, through a small
interface in `internal/disruption`:

```go
type Source interface {
	Name() string
	Detect(node *corev1.Node) (Signal, bool)
}
```

There are three sources: `aws-node-termination-handler`, `karpenter` and
`cordon`. A policy picks them in `spec.nodeDisruption.sources`. The first
two are on by default. Cordon is opt-in because a cordon on its own does not
mean the pods will move. When several sources fire on one node, the earliest
deadline wins.

A Signal may carry its own deadline (Karpenter's timestamp). When it does
not, ebb uses the policy's `noticePeriod` (default 2m), counted from when it
first saw the signal. It stamps that time on the Node as
`ebb.umer.dev/notice-seen`, so a controller restart does not move the
deadline. The stamp is removed once no built-in source fires on the node.
Checking every source, not only the policy's, keeps two policies with
different sources from clearing each other's stamp.

The pacing reuses the rollout pacer (ADR 2). Pods on a noticed node drain
ahead of rollout pods, earliest cut-off first, where the cut-off is the
deadline minus `safetyMargin`. Each tick `drain.ScheduleNotice` raises the
shared close rate to the smallest value that meets every cut-off, capped at
`maxRateDuringNotice`. Anything still open at the cut-off is closed in one
go and counted as a missed deadline.

## Consequences

- Supporting another tool means one more Source and an enum value in the
  CRD. Nothing in the controller changes.
- ebb depends on NTH or Karpenter being installed and configured to taint.
  NTH only taints with `taintNode: true`. Without it, the `cordon` source is
  the fallback, with the notice period as the deadline.
- ebb needs get, list, watch and patch on Nodes.
- The notice period is a guess for sources without a deadline. If NTH sees
  the interruption late, ebb's deadline is later than the real one. Keep
  `safetyMargin` above NTH's polling interval.
- Escalating the rate trades a bigger reconnect spike for fewer sessions
  dropped at the deadline. `maxRateDuringNotice` is where the user makes
  that trade.
- If every policy with node disruption is deleted while a node still has a
  stamp, the stamp stays until a policy sees the node again.
