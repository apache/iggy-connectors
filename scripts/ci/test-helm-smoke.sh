#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

set -euo pipefail

work=$(mktemp -d)
export KUBECONFIG="$work/kubeconfig"
cluster="iggy-connectors-${RANDOM}-$$"
cleanup() {
  if [[ "$?" != 0 ]]; then
    kubectl get pods || true
    kubectl describe pods || true
    kubectl logs deployment/iggy-connectors --tail=80 || true
  fi
  kind delete cluster --name "$cluster"
  rm -rf "$work"
}
trap cleanup EXIT

kind create cluster --name "$cluster" --image kindest/node:v1.35.0 --wait 120s
server=$(python3 -c 'import tomllib; print(tomllib.load(open("core/core/server/Cargo.toml", "rb"))["package"]["version"])')
helm install iggy core/helm/charts/iggy --wait --timeout 5m --set ui.enabled=false \
  --set-string "server.image.tag=$server" -f - <<'YAML'
server:
  env:
    - name: IGGY_HTTP_ADDRESS
      value: "0.0.0.0:3000"
    - name: IGGY_TCP_ADDRESS
      value: "0.0.0.0:8090"
    - name: IGGY_SHARDING_CPU_ALLOCATION
      value: "1"
    - name: IGGY_SHARDING_PIN_CORES
      value: "false"
YAML

kubectl exec deployment/iggy -- iggy -u iggy -p changeit stream create example_stream
kubectl exec deployment/iggy -- iggy -u iggy -p changeit topic create example_stream example_topic 1 none 1d --durability persisted

chart=helm/charts/iggy-connectors
kubectl apply -f "$chart/examples/state.yaml"
helm package "$chart" --destination "$work"
helm install iggy-connectors "$work"/iggy-connectors-*.tgz --wait --timeout 5m \
  -f "$chart/examples/random-stdout.yaml" --set state.existingClaim=connector-state

check_delivery() {
  local logs
  for _ in {1..60}; do
    if logs=$(kubectl logs deployment/iggy-connectors) &&
      [[ "$logs" == *"Stdout sink"*"received:"*"test_field"*"hello!"* ]] &&
      kubectl exec deployment/iggy-connectors -- test -s /app/local_state/source_random.state; then
      return 0
    fi
    sleep 2
  done
  echo "Timed out waiting for the Stdout sink and the Random source checkpoint" >&2
  return 1
}
check_delivery
kubectl rollout restart deployment/iggy-connectors
kubectl rollout status deployment/iggy-connectors --timeout=3m
check_delivery
kubectl logs deployment/iggy-connectors | grep -F 'Restored state for Random source'
