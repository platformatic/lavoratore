# Running a Worker project on Kubernetes

How to take a Cloudflare Workers project with Durable Objects, with its `wrangler.jsonc` and its `src/`, and run it with Lavoratore on several pods. Parts 1 and 2 need a Kubernetes cluster, Valkey and Postgres. Part 3 adds what the [Intelligent Command Center](https://icc.platformatic.dev/) (ICC) needs to manage the application. The example is a Durable Object counter declared with the Wrangler `exports`; a project declared with `migrations` differs only where noted.

For what Lavoratore supports and how it is configured, see the [overview](overview.md), [Durable Objects](durable-objects.md) and the [configuration reference](configuration.md).

## 1. The Watt project

Lavoratore runs the Worker as an application of a Watt instance. The Watt project wraps the Worker with the two helper applications and the dependencies:

```
durable-counter/
  package.json
  watt.json                       # the Watt instance
  Dockerfile
  services/
    counter/                      # the Worker, copied as it is
      package.json
      watt.json                   # the Lavoratore configuration
      wrangler.jsonc
      src/index.ts
    caposquadra/                  # members and alarms of the Watt instance
      package.json
      watt.json
    replication/                  # replicas of the objects in Postgres or S3
      package.json
      watt.json
```

Lavoratore requires Node.js 24.15 or later. The packages are restricted packages of the `@platformatic` organization: `npm install` needs an account with access to them, locally and in the image build.

`package.json`:

```json
{
  "name": "durable-counter",
  "private": true,
  "type": "module",
  "dependencies": {
    "@platformatic/lavoratore": "^0.4.0",
    "@platformatic/lavoratore-caposquadra": "^0.4.0",
    "@platformatic/lavoratore-replication": "^0.4.0",
    "@platformatic/runtime": "^3.79.0",
    "wattpm": "^3.79.0"
  },
  "engines": { "node": ">=24.15.0" }
}
```

`watt.json`:

```json
{
  "$schema": "https://schemas.platformatic.dev/wattpm/3.0.0.json",
  "server": { "hostname": "0.0.0.0", "port": "{PORT}" },
  "entrypoint": "counter",
  "applications": [
    { "id": "counter", "path": "./services/counter", "workers": "{PLT_WORKERS}" },
    { "id": "lavoratore-caposquadra", "path": "./services/caposquadra", "management": true },
    { "id": "lavoratore-replication", "path": "./services/replication" }
  ],
  "logger": { "level": "{PLT_LOG_LEVEL}" },
  "metrics": { "enabled": true, "hostname": "0.0.0.0", "port": "{PLT_METRICS_PORT}" }
}
```

- wattpm 3.79.0 or later runs the `durable-objects:*` commands of these applications as listed; earlier versions need `config` set on each application (see [applying the changes](durable-objects.md#applying-the-changes)).
- `lavoratore-caposquadra` needs the `management` grant; it refreshes the member record and delivers the alarms of the Watt instance from one thread (see [lavoratore-caposquadra](durable-objects.md#lavoratore-caposquadra)). Without it everything still works, with a warning at startup.
- The `{VARIABLES}` are read from the environment, or from a `.env` file in the project root.

`services/counter/watt.json`, the Lavoratore configuration of the Worker:

```json
{
  "$schema": "https://schemas.platformatic.dev/@platformatic/lavoratore/0.12.0.json",
  "module": "@platformatic/lavoratore",
  "lavoratore": {
    "durableObjects": {
      "storage": { "path": "{PLT_DO_STORAGE_PATH}", "replica": "{PLT_DO_REPLICA_URL}" },
      "placement": {
        "type": "coordinator",
        "redis": "{PLT_DO_VALKEY_URL}",
        "keyPrefix": "durable-counter",
        "memberId": "{PLT_INSTANCE_ID}",
        "listen": { "host": "0.0.0.0", "port": "{PLT_DO_PORT}" },
        "strategy": "least-loaded",
        "ttl": 15,
        "leaseTtl": 5000
      },
      "secret": "{PLT_DO_SECRET}",
      "idleTimeout": 60000
    }
  }
}
```

- The `coordinator` placement spreads the objects over the pods, through Valkey, and forwards the calls between them on the `listen` port (see [placement](durable-objects.md#placement)). `keyPrefix` must differ between applications sharing the Valkey server.
- `storage.replica` replicates every object database to Postgres (or S3), so that an object restarts on another pod with its data when its pod dies (see [replication](durable-objects.md#replication)). The catalog of the Durable Object classes lives there too. Use a database per application.
- `secret` signs the object IDs and authenticates the pods between them: set your own.

`services/caposquadra/watt.json` and `services/replication/watt.json` only name their module:

```json
{ "$schema": "https://schemas.platformatic.dev/@platformatic/lavoratore-caposquadra/0.12.0.json", "module": "@platformatic/lavoratore-caposquadra" }
```

```json
{ "$schema": "https://schemas.platformatic.dev/@platformatic/lavoratore-replication/0.12.0.json", "module": "@platformatic/lavoratore-replication" }
```

Each of the three applications has a `package.json` with `"type": "module"`. The Worker is copied as it is: Lavoratore reads `main`, the Durable Object bindings and the `exports` or the `migrations` from `wrangler.jsonc`, and ignores the fields it does not use, such as `account_id`. Two things differ from Wrangler:

- TypeScript runs with Node.js type stripping, which resolves the imports as written: relative imports need their extension, `import { Room } from './room.ts'` (see [TypeScript](overview.md#typescript)).
- The classes declared with the `exports` exist once the `durable-objects:apply` command has run for the deployment (see below). Classes declared with `migrations` need no command.

The variables used above, with the values of the Dockerfile below:

| Variable | Example | Purpose |
| --- | --- | --- |
| `PORT` | `3042` | HTTP port of the Watt instance |
| `PLT_DO_PORT` | `3043` | Port of the WebSocket listener between pods |
| `PLT_METRICS_PORT` | `9090` | Metrics, and the `/ready` and `/status` probes |
| `PLT_WORKERS` | `2` | Threads of the Worker application |
| `PLT_LOG_LEVEL` | `info` | |
| `PLT_INSTANCE_ID` | the pod name | Member ID, unique per pod |
| `PLT_DO_VALKEY_URL` | `redis://:default@valkey.default.svc.cluster.local:6379` | Placement and member records |
| `PLT_DO_REPLICA_URL` | `postgres://postgres:postgres@postgres.default.svc.cluster.local:5432/durable_counter` | Replicas and catalog |
| `PLT_DO_STORAGE_PATH` | `/tmp/durable-objects` | Local cache of the object databases |
| `PLT_DO_SECRET` | | Signs the IDs, authenticates the pods |

To try the project on one machine, run Valkey and Postgres locally, put the variables in `.env`, apply the classes and start one or more instances with different ports and IDs:

```sh
npm install
npx wattpm counter:durable-objects:apply
PLT_INSTANCE_ID=local-1 PORT=3042 PLT_DO_PORT=3043 PLT_METRICS_PORT=9090 npx wattpm start
```

## 2. Kubernetes

### Image

```dockerfile
FROM node:24-slim
WORKDIR /app
COPY ./ ./
RUN --mount=type=secret,id=npmrc,target=/root/.npmrc npm install --omit=dev --no-audit --no-fund
EXPOSE 3042 3043 9090
ENV PORT=3042 PLT_DO_PORT=3043 PLT_METRICS_PORT=9090 PLT_LOG_LEVEL=info PLT_WORKERS=2 \
    PLT_DO_STORAGE_PATH=/tmp/durable-objects \
    PLT_DO_VALKEY_URL="redis://:default@valkey.default.svc.cluster.local:6379" \
    PLT_DO_REPLICA_URL="postgres://postgres:postgres@postgres.default.svc.cluster.local:5432/durable_counter"
CMD ["npx", "wattpm", "start"]
```

With a `.dockerignore` listing `node_modules` and `.lavoratore`. The npmrc secret gives the build the npm token for the restricted packages without copying it into the image:

```sh
docker build --secret id=npmrc,src=$HOME/.npmrc -t registry.example.com/durable-counter:v1 .
```

Set `PLT_DO_SECRET`, and the credentials of Valkey and Postgres, from a Secret of the Deployment rather than in the image. To identify deployments by an ID of your own instead of their configuration fingerprint, bake `PLT_DEPLOYMENT_ID` into the image (see the [example](durable-objects.md#example-deployment-id-baked-into-the-image)). The deployment pipeline establishes their order by running the apply command before each rollout.

### Deployment

Two pods, each identified by its name, with both ports exposed and a Service on the HTTP one:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata: { name: durable-counter }
spec:
  replicas: 2
  selector: { matchLabels: { app: durable-counter } }
  template:
    metadata: { labels: { app: durable-counter } }
    spec:
      containers:
        - name: durable-counter
          image: registry.example.com/durable-counter:v1
          env:
            - name: PLT_INSTANCE_ID
              valueFrom: { fieldRef: { fieldPath: metadata.name } }
            - name: PLT_DO_SECRET
              valueFrom: { secretKeyRef: { name: durable-counter, key: secret } }
          ports: [{ containerPort: 3042 }, { containerPort: 3043 }]
          readinessProbe: { httpGet: { path: /ready, port: 9090 }, periodSeconds: 5 }
          livenessProbe: { httpGet: { path: /status, port: 9090 }, periodSeconds: 10 }
---
apiVersion: v1
kind: Service
metadata: { name: durable-counter }
spec:
  selector: { app: durable-counter }
  ports: [{ port: 3042, targetPort: 3042 }]
```

The pods find each other through Valkey, by the address they listen on, so they need no Service for the `PLT_DO_PORT`. A pod which dies shows as dead to the others after `placement.ttl` seconds, and its objects restart elsewhere from the replica; calls to them fail with `Cannot connect to the member ...` until then.

A pod which stops, as during a rolling update or a scale-down, moves its objects to the other pods first, within `placement.drainTimeout` (10 seconds), see [draining a member](durable-objects.md#draining-a-member): the objects are served by their new pod at once. Each object costs a round trip to its new pod, the upload of its last writes and its restore there, so a pod with many or large objects needs a longer `placement.drainTimeout`, a `gracefulShutdown` of the runtime above it, and a `terminationGracePeriodSeconds` above both; the default of 30 seconds suits a few hundred small objects per pod. The objects the drain could not move within the timeout stay placed on the stopped pod until its record expires, `placement.ttl`, then restart on another pod from the replica at their next call, with their warm state lost. A planned scale-down can avoid the deadline: `durable-objects:move --from <memberId>` drains a pod without one, before the replica count changes.

The pods also [rebalance](durable-objects.md#rebalancing) the objects between them every 30 seconds: a pod added by a scale-up receives its share within a few rounds, and during a rolling update the pods of the new deployment receive the objects of the old ones while both run, which leaves less for the shutdown drain. Give the rollout time for it with `minReadySeconds` on the Deployment, a few rounds, and keep `maxSurge` so that new pods run next to the old ones. The old and the new version serve the same objects during the overlap, and an object can return to the old version if the new one goes away: ship additive changes of the stored data first, and make destructive ones once the old version has stopped, as on Cloudflare.

### Durable Object classes

With the `exports`, the classes of a deployment are created, renamed and deleted by one command, run once per deployment before its rollout, from the same image and environment (see [applying the changes](durable-objects.md#applying-the-changes)):

```sh
wattpm counter:durable-objects:apply
```

Until it runs, the pods of that deployment are up and members, but serve none of the classes: they log "This deployment was not applied" at startup, and the calls fail with `PLT_LAVORATORE_DO_UNAVAILABLE`, "needs the changes of this deployment". Once it runs, the running pods serve within `catalogRefreshInterval` (10 seconds), without restarting. The first deployment needs it too.

When `PLT_DEPLOYMENT_ID` is set, run apply for every new ID, even when the `exports` are unchanged: the command records the new deployment with no class changes. Skew protection routes requests to the appropriate deployment, but that deployment still needs to be applied before it can serve its Durable Objects. Without `PLT_DEPLOYMENT_ID`, Lavoratore uses the declaration's fingerprint: an unchanged declaration reuses the already applied identity and needs no additional apply. Scaling an already applied deployment needs no additional apply either.

In a pipeline, run it as a Job and wait for it before updating the Deployment, as in the [example](durable-objects.md#example-deployment-id-baked-into-the-image). On a local cluster, a pod from the image does:

```sh
kubectl run do-apply --rm -i --restart=Never --image=registry.example.com/durable-counter:v1 \
  --env=PLT_INSTANCE_ID=do-apply --env=PLT_DO_SECRET=... --command -- npx wattpm counter:durable-objects:apply
```

`wattpm counter:durable-objects:status`, run the same way, shows the catalog and what the configuration of the image would change, before and after applying it. Applying a configuration older than the last one applied is refused, so a rollback to an image whose `exports` differ needs a new deployment declaring the classes again.

With `migrations`, nothing runs: every pod runs its migrations when it starts, and the first one with new migrations records them in the catalog. The project can later move to the `exports` by listing its current classes there and removing the migrations; the first `apply` then records the deployment with 0 changes, and the data is kept. Once a deployment used the `exports`, migrations are rejected.

### Checking

```sh
kubectl rollout status deployment/durable-counter
kubectl run curl --rm -i --restart=Never --image=curlimages/curl -- -s -X POST http://durable-counter:3042/counter/demo
```

The counter continues from its value across rollouts, renames of its class and the loss of its pod.

## 3. ICC

ICC manages Watt instances through [watt-extra](https://github.com/platformatic/watt-extra), a wrapper of wattpm which reports the application to ICC, receives its configuration from it and runs its scheduled jobs. See [First App Deployment](https://icc.platformatic.dev/installation/first-app-deployment/) in the ICC documentation for the general requirements; for a Lavoratore project they amount to:

- `"managementApi": true` in `watt.json`, which watt-extra uses to read the Watt instance, and the metrics enabled on a port of their own, which ICC scrapes.
- `@platformatic/watt-extra` among the dependencies, started instead of wattpm, with `PLT_ICC_URL` pointing to the ICC service. Without `PLT_ICC_URL`, watt-extra runs the project as wattpm does.
- The labels of the pods: `platformatic.dev/monitor: prometheus` for the metrics, and `app.kubernetes.io/name`, from which watt-extra takes the application name when `PLT_APP_NAME` is not set.

`package.json` gains the dependency:

```json
"@platformatic/watt-extra": "^1.0.0"
```

`watt.json` gains:

```json
"managementApi": true
```

The Dockerfile starts watt-extra:

```dockerfile
FROM node:24-slim
WORKDIR /app
COPY ./ ./
RUN --mount=type=secret,id=npmrc,target=/root/.npmrc npm install --omit=dev --no-audit --no-fund
EXPOSE 3042 3043 9090
ENV PORT=3042 PLT_DO_PORT=3043 PLT_METRICS_PORT=9090 PLT_LOG_LEVEL=info PLT_WORKERS=2 \
    PLT_DO_STORAGE_PATH=/tmp/durable-objects \
    PLT_DO_VALKEY_URL="redis://:default@valkey.default.svc.cluster.local:6379" \
    PLT_DO_REPLICA_URL="postgres://postgres:postgres@postgres.default.svc.cluster.local:5432/durable_counter" \
    PLT_ICC_URL="http://icc.platformatic.svc.cluster.local"
CMD ["npx", "watt-extra", "start"]
```

Adjust `PLT_ICC_URL` if ICC is installed in another namespace. The Deployment is the one of the previous part, in the namespace of ICC, with the labels, the named ports and the metrics port on the Service:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: durable-counter
  namespace: platformatic
  labels: { app.kubernetes.io/name: durable-counter }
spec:
  replicas: 2
  selector: { matchLabels: { app.kubernetes.io/name: durable-counter } }
  template:
    metadata:
      labels:
        app.kubernetes.io/name: durable-counter
        platformatic.dev/monitor: prometheus
    spec:
      containers:
        - name: durable-counter
          image: registry.example.com/durable-counter:v1
          env:
            - name: PLT_INSTANCE_ID
              valueFrom: { fieldRef: { fieldPath: metadata.name } }
            - name: PLT_DO_SECRET
              valueFrom: { secretKeyRef: { name: durable-counter, key: secret } }
          ports:
            - { name: app, containerPort: 3042 }
            - { name: objects, containerPort: 3043 }
            - { name: metrics, containerPort: 9090 }
          readinessProbe: { httpGet: { path: /ready, port: metrics }, periodSeconds: 5 }
          livenessProbe: { httpGet: { path: /status, port: metrics }, periodSeconds: 10 }
---
apiVersion: v1
kind: Service
metadata:
  name: durable-counter
  namespace: platformatic
spec:
  selector: { app.kubernetes.io/name: durable-counter }
  ports:
    - { name: app, port: 3042, targetPort: 3042 }
    - { name: metrics, port: 9090, targetPort: 9090 }
```

The Durable Object classes are applied as in the previous part: run `wattpm counter:durable-objects:apply` from the image, with its environment, before the first rollout and every rollout with a new `PLT_DEPLOYMENT_ID`, even if the `exports` are unchanged. Without an explicit ID, apply when the declaration's fingerprint changes. ICC itself does not run it, including when skew protection is enabled. The image already built for a rollout can be found by label:

```sh
IMAGE=$(kubectl -n platformatic get deploy -l app.kubernetes.io/name=durable-counter \
  --sort-by=.metadata.creationTimestamp -o jsonpath='{.items[-1:].spec.template.spec.containers[0].image}')
kubectl -n platformatic run do-apply --rm -i --restart=Never --image=$IMAGE \
  --env=PLT_INSTANCE_ID=do-apply --env=PLT_DO_SECRET=... --command -- npx wattpm counter:durable-objects:apply
```

Once the pods start, the application appears in the Watts page of ICC, with its pods, metrics and logs; the route ICC creates serves it under `/durable-counter` on the gateway, or on the hostname set with the `plt.dev/hostname` label. Scaling from ICC needs no new apply: the new pods run the same image and find the classes recorded for it.
