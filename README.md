# canary-operator

A Kubernetes operator that does progressive canary rollouts of Deployments:
shift a percentage of replicas to a new image in gated steps, watch health,
promote automatically when every step passes, roll back automatically when
one fails.

Built with controller-runtime. No webhooks, no service mesh required: the
operator manages plain Deployments, so it works on any cluster.

```
      CanaryRollout (CRD)
            │ reconcile
            ▼
  ┌──────────────────┐  scale down   ┌───────────────────┐
  │ stable Deployment │◄─────────────│ canary Deployment │  (created/adopted,
  │   web  (8 pods)   │              │ web-canary (2 pods)│   new image)
  └──────────────────┘               └───────────────────┘
        invariant: stable + canary == original replicas
```

## What it does

- **Step schedule**: `steps: [{weight: 10, pauseSeconds: 60}, ...]` moves
  N% of total replicas to a canary Deployment running `spec.image`, keeping
  total serving capacity constant at every step (canary rounds up, stable
  absorbs the remainder).
- **Health gates**: a step fails if the canary is not fully ready within
  `progressDeadlineSeconds`, or if container restarts across canary pods
  exceed `maxRestarts`. Failure = automatic rollback: canary deleted, stable
  restored to its original replica count, phase `Failed` with a reason.
- **Promotion**: after the last step's pause, the stable Deployment is
  updated to the new image, waited to full readiness (capacity never drops),
  and the canary is removed. Phase `Succeeded`.
- **Crash-safe by construction**: all state lives in the CRD status and the
  cluster. Every reconcile re-derives its decisions from observed state;
  the canary is found by deterministic name + labels and adopted, never
  double-created. Kill the operator at any point and it resumes.
- **Cleanup finalizer**: deleting a mid-flight rollout restores the stable
  Deployment and removes the canary before the CR goes away.

## Verified behavior (envtest: real kube-apiserver + etcd, not mocks)

`make test` runs six scenarios against a real API server:

| test | what it proves |
|---|---|
| HappyPathPromotion | 20% -> 50% -> promote; image flipped, replicas restored, canary gone; capacity invariant checked at each step |
| DeadlineRollback | canary never ready -> `Failed`, stable restored, stable image untouched |
| RestartBudgetRollback | crash-looping canary pod (restarts > budget) -> rollback, even while the Deployment reads Ready |
| DeletionCleanup | delete mid-step -> finalizer restores stable, removes canary |
| AdoptionIdempotency | spec change mid-step converges the existing canary (no AlreadyExists) |
| WeightMath | rounding: nonzero weight always >= 1 pod, never > total |

The RestartBudgetRollback test caught a real bug during development: the
health gate stopped firing while a rollout was parked at a pause step
(pod restarts don't bump the owned Deployment's generation, so nothing
requeued the reconciler). Fixed with a bounded requeue during holds; the
test now locks that behavior in.

## Run it

```bash
make            # generate (deepcopy + CRD), build, vet
make test       # envtest integration suite (downloads kube-apiserver on first run)

# against a real cluster (current kubeconfig context):
kubectl apply -f config/crd/
make run
kubectl apply -f config/samples/rollout.yaml
kubectl get canaryrollouts -w   # TARGET, PHASE, STEP, CANARY, STABLE columns
```

## Real-cluster acceptance run (kind)

Beyond envtest, the operator was exercised end-to-end on a kind cluster with
real nginx pods and real kubelet readiness:

- **Promotion**: `web` (nginx:1.27, 4 replicas) rolled to nginx:1.29 through
  25% -> 50% steps; observed final state: `image=nginx:1.29 replicas=4`,
  canary Deployment deleted, phase `Succeeded/Promoted`.
- **Rollback**: a rollout to `nginx:this-tag-does-not-exist` (ImagePullBackOff,
  a failure mode envtest cannot produce) hit the 30s progress deadline and
  rolled back: stable restored to 4 ready replicas on the previous image,
  canary deleted, phase `Failed` with reason `canary not ready within 30s at
  step 0`.

## Design notes

- **Status is the state machine.** `stepIndex`, `stepStartTime`,
  `canaryReadySince`, `originalReplicas` fully determine what the next
  reconcile does. No in-memory state, no informers beyond the standard
  caches, safe under leader-elected HA (`--leader-elect`).
- **Owned Deployments trigger reconciles.** The canary carries an owner
  reference, so its status changes wake the controller; pause holds use
  bounded requeues because pod-level events (restarts) don't propagate
  through the Deployment's generation.
- **The capacity invariant is the point.** Naive canarying (scale up canary,
  then scale down stable, or vice versa) either over-provisions or drops
  capacity. Here both sides move in one reconcile pass and the tests assert
  `stable + canary == original` at every observed step.
