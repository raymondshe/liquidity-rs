#!/usr/bin/env bash
# Deploy the XAU/USD external mark source into the local quickstart cluster and
# wire it into both market-data services. Idempotent: re-run after editing
# scripts/xau-index-feed.py to roll out the updated feed.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NS="${MATCHENGINE_NAMESPACE:-match-quickstart}"
NAME="${XAU_INDEX_NAME:-quick-xau-index}"
PORT="${XAU_INDEX_PORT:-24831}"
INSTRUMENT="${XAU_INSTRUMENT:-26}"
FALLBACK="${XAU_FALLBACK_PRICE:-3565}"
URL="http://${NAME}.${NS}.svc.cluster.local:${PORT}"

kubectl -n "$NS" create configmap "$NAME" \
  --from-file=feed.py="$ROOT/scripts/xau-index-feed.py" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl apply -f - <<EOF
apiVersion: apps/v1
kind: Deployment
metadata:
  name: ${NAME}
  namespace: ${NS}
  labels:
    app.kubernetes.io/name: match-xau-index
    app.kubernetes.io/part-of: matchengine-quickstart
spec:
  replicas: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: match-xau-index
  template:
    metadata:
      labels:
        app.kubernetes.io/name: match-xau-index
        app.kubernetes.io/part-of: matchengine-quickstart
    spec:
      automountServiceAccountToken: false
      enableServiceLinks: false
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        runAsGroup: 10001
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: feed
          image: python:3.12-alpine
          imagePullPolicy: IfNotPresent
          command: ["python", "/app/feed.py"]
          args:
            - --port
            - "${PORT}"
            - --interval
            - "1.0"
            - --timeout
            - "3.0"
          env:
            - name: PYTHONUNBUFFERED
              value: "1"
            - name: XAU_FALLBACK_PRICE
              value: "${FALLBACK}"
          ports:
            - name: http
              containerPort: ${PORT}
          readinessProbe:
            httpGet:
              path: /ready
              port: http
            initialDelaySeconds: 2
            periodSeconds: 5
            timeoutSeconds: 3
            failureThreshold: 6
          livenessProbe:
            httpGet:
              path: /healthz
              port: http
            initialDelaySeconds: 5
            periodSeconds: 15
            timeoutSeconds: 5
            failureThreshold: 4
          resources:
            requests:
              cpu: 5m
              memory: 32Mi
            limits:
              cpu: 250m
              memory: 128Mi
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: ["ALL"]
          volumeMounts:
            - name: feed
              mountPath: /app
              readOnly: true
      volumes:
        - name: feed
          configMap:
            name: ${NAME}
---
apiVersion: v1
kind: Service
metadata:
  name: ${NAME}
  namespace: ${NS}
  labels:
    app.kubernetes.io/name: match-xau-index
    app.kubernetes.io/part-of: matchengine-quickstart
spec:
  selector:
    app.kubernetes.io/name: match-xau-index
  ports:
    - name: http
      port: ${PORT}
      targetPort: http
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: ${NAME}-marketdata-egress
  namespace: ${NS}
  labels:
    app.kubernetes.io/part-of: matchengine-quickstart
spec:
  podSelector:
    matchLabels:
      app.kubernetes.io/name: match-marketdata
  policyTypes:
    - Egress
  egress:
    - to:
        - podSelector:
            matchLabels:
              app.kubernetes.io/name: match-xau-index
      ports:
        - protocol: TCP
          port: ${PORT}
EOF

# A configmap-only update does not change the Deployment pod template, so
# explicitly restart to pick up an edited feed script.
kubectl -n "$NS" rollout restart "deployment/${NAME}"
kubectl -n "$NS" rollout status "deployment/${NAME}" --timeout=120s

# Add the XAU mark source to both MarketDataService CRs. The operator renders
# the CR spec into --mark-url flags and rolls the deployments.
for service in quickstart-marketdata quickstart-marketdata-history; do
  patch="$(
    kubectl -n "$NS" get marketdataservice "$service" -o json | python3 -c '
import json, sys
name, instrument, url = sys.argv[1], int(sys.argv[2]), sys.argv[3]
obj = json.load(sys.stdin)
marks = obj["spec"].get("markSources") or []
marks = [mark for mark in marks if mark.get("symbol") != "xauusd"]
marks.append({
    "symbol": "xauusd",
    "instrument": instrument,
    "url": url,
    "pollMs": 1000,
})
print(json.dumps({"spec": {"markSources": marks}}))
' "$service" "$INSTRUMENT" "$URL"
  )"
  kubectl -n "$NS" patch marketdataservice "$service" --type=merge -p "$patch" >/dev/null
done

# Wait for the operator to reconcile the CR patch into running pod args.
for service in quickstart-marketdata quickstart-marketdata-history; do
  for _ in $(seq 1 120); do
    if kubectl -n "$NS" get deploy "$service" \
      -o jsonpath='{.spec.template.spec.containers[0].args}' 2>/dev/null \
      | grep -q "${URL}"; then
      break
    fi
    sleep 1
  done
  kubectl -n "$NS" rollout status "deployment/${service}" --timeout=120s
done

echo "XAU/USD mark source ready: ${URL}/v1/mark/${INSTRUMENT}"
