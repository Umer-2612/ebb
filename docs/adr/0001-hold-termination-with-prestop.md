# 1. Hold pod termination with a preStop hook

Status: accepted (v1)

## Context

During a rollout the ReplicaSet controller deletes old pods. Once a pod has a
deletion timestamp, the kubelet runs its preStop hook, sends SIGTERM, and
kills the containers when `terminationGracePeriodSeconds` runs out. ebb needs
the old pod to stay alive while its sessions are closed in small batches.

Two ways to do that came up:

1. A finalizer on the pod.
2. A preStop hook that blocks until the pod has no sessions left.

A finalizer only keeps the Pod object in the API server. The kubelet still
stops the containers on its own schedule, so the sessions die with the
process while the object lingers. It would also leave stuck Pod objects
behind if the controller is down, and needs a mutating webhook or the
controller racing pod creation to add it.

A preStop hook runs inside the kubelet's termination sequence, before SIGTERM.
While it blocks, the container keeps running and keeps serving its existing
sessions. The pod is already out of Service endpoints (it is terminating and
ebb has set its readiness gate to False), so it gets no new connections.

## Decision

Use a preStop `httpGet` hook against the SDK's `/ebb/wait` endpoint. The
endpoint returns when the pod has no open sessions, or when the SDK's wait
timeout passes, at which point it closes whatever is left with code 1001.

The controller keeps closing sessions on terminating pods at the policy's
pace. Terminating pods are drained before pods that are still running,
earliest deadline first.

Users must set `terminationGracePeriodSeconds` above `drainDeadline`
(the chat example uses 330s for a 5m deadline) so the kubelet does not cut
the hook short.

## Consequences

- No webhook and no finalizer cleanup. If the controller is down, the hook
  still returns at the SDK's timeout and the pod exits normally.
- Apps must expose the SDK endpoints and add the hook to their pod template.
  This is three lines of YAML and is shown in `examples/chat/deploy/ebb`.
- A long grace period also delays node drains and evictions for these pods.
  That is the cost of keeping sessions alive and is the same trade-off any
  long preStop hook makes.
- The deadline is enforced twice: by the controller (it closes the rest at
  `drainDeadline`) and by the SDK wait timeout. The second one is the safety
  net for a missing controller.
