# 2. Pace closes in the controller, across all pods

Status: accepted (v1)

## Context

The point of ebb is to cap how fast clients reconnect during a rollout. Each
old pod could pace itself (close N sessions per second after SIGTERM), but the
reconnect rate the new pods see is the sum over every old pod that happens to
be draining at the same time. With `maxUnavailable` above one, or with
several old pods terminating together, per-pod pacing multiplies the rate.

## Decision

The controller owns one token bucket per DrainPolicy
(`internal/drain.Pacer`). Every tick it reads session counts from the old
pods, takes a budget from the bucket, splits it across pods with
`drain.Plan`, and calls each pod's `/ebb/drain?count=N` endpoint.

- The budget never builds up past one second, so a slow or restarted
  controller does not release a burst.
- Jitter widens or narrows each refill so ticks across controllers do not
  line up.
- `maxSessionsPerNewPod` caps the budget by the free capacity on ready new
  pods.
- The SLO guard skips the budget for the tick when the Prometheus query is
  above its threshold, or when the query fails.
- A pod past its deadline is closed in full regardless of budget or SLO,
  because the kubelet is about to kill it anyway.

## Consequences

- The rate in the spec is the rate the cluster sees, regardless of rollout
  settings.
- The controller has to reach every pod's SDK port directly. NetworkPolicies
  must allow traffic from the controller namespace to that port.
- Only one controller replica should pace at a time, so leader election is
  on by default.
- Pacer state lives in memory. A controller restart resets it, which at worst
  gives one second of budget early.
