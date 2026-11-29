# ebb

A Kubernetes controller that drains long-lived WebSocket sessions at a steady
pace during a Deployment rollout, so clients move to new pods a few at a time
instead of all reconnecting at once.

Work in progress.
