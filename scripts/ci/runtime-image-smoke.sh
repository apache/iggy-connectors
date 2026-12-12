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

# shellcheck source-path=SCRIPTDIR
source "$(dirname "${BASH_SOURCE[0]}")/lib/init.sh"

# Check the image contents, plugin dependencies, FFI exports and runtime HTTP client.
#
# reqwest verifies TLS against the system CA store and refuses to build a
# client when the store is empty, even for http:// URLs. Host-based tests
# always run with system certificates, so only a run of the image itself can
# catch an image that ships without them.
#
# The check starts the image with HTTP state storage, which builds the client
# at startup before the runtime connects to Iggy. It passes only when the
# runtime logs that the client was built. No Iggy server or state server is
# needed, because the runtime builds the client without connecting to either.
#
# Usage: runtime-image-smoke.sh <image> [fat|slim]

readonly SUCCESS_LINE="State will be stored via HTTP"
readonly CA_FAILURE_LINE="Failed to build the state HTTP client"
readonly TIMEOUT_SECONDS=30

if [[ $# -lt 1 || $# -gt 2 || ! ${2-fat} =~ ^(fat|slim)$ ]]; then
  echo "Usage: $0 <image> [fat|slim]" >&2
  exit 1
fi
image="$1"
flavor="${2-fat}"

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$repo_root"
expected=""
if [[ "$flavor" == fat ]]; then
  inventory=$(scripts/ci/connector-plugins.sh --inventory)
  expected=$(awk '{print "lib" $1 ".so"}' <<<"$inventory" | LC_ALL=C sort)
fi

actual=$(docker run --rm --entrypoint sh "$image" -ec '
  for file in /usr/share/doc/iggy-connect/LICENSE-binary /usr/share/doc/iggy-connect/NOTICE; do
    test -s "$file" || { echo "Missing or empty file: $file" >&2; exit 1; }
  done
  for plugin in /usr/local/lib/*.so; do
    [ -f "$plugin" ] || continue
    deps=$(ldd -r "$plugin" 2>&1) || { echo "$plugin: $deps" >&2; exit 1; }
    case "$deps" in
      *"not found"*|*"undefined symbol"*) echo "$plugin: $deps" >&2; exit 1 ;;
    esac
    echo "${plugin##*/}"
  done
' | LC_ALL=C sort)
if ! diff -u <(echo "$expected") <(echo "$actual"); then
  echo "FAIL: unexpected plugin set in $image ($flavor)" >&2
  exit 1
fi

container=$(docker create \
  --volume "$repo_root/runtime/config.toml:/app/config.toml:ro" \
  --env IGGY_CONNECTORS_CONFIG_PATH=/app/config.toml \
  --env IGGY_CONNECTORS_STATE_STORAGE=http \
  --env IGGY_CONNECTORS_STATE_HTTP_URL=http://127.0.0.1:9999 \
  "$image")
libs=""
trap '
  docker rm -f "$container" >/dev/null 2>&1 || true
  if [[ -n "$libs" ]]; then rm -rf "$libs"; fi
' EXIT

# The runtime connects to the broker before dlopen. Check the non-optional
# SinkApi and SourceApi symbols on the host without shipping binutils.
if [[ "$flavor" == fat ]]; then
  libs=$(mktemp -d)
  docker cp "$container:/usr/local/lib/." "$libs"
  while IFS=$'\t' read -r name kind; do
    case "$kind" in
      sinks) required=(iggy_sink_open iggy_sink_consume iggy_sink_close iggy_sink_version) ;;
      sources) required=(iggy_source_open iggy_source_handle_v2 iggy_source_batch_result iggy_source_close iggy_source_version) ;;
      *) echo "Unexpected plugin type for $name: $kind" >&2; exit 1 ;;
    esac
    exports=$(nm -D --defined-only -P "$libs/lib$name.so" | awk '$2 == "T" {print $1}')
    for symbol in "${required[@]}"; do
      if ! grep -Fxq "$symbol" <<<"$exports"; then
        echo "FAIL: lib$name.so does not export $symbol" >&2
        exit 1
      fi
    done
  done <<<"$inventory"
fi

docker start "$container" >/dev/null
deadline=$((SECONDS + TIMEOUT_SECONDS))
while :; do
  logs="$(docker logs "$container" 2>&1)"
  if grep -qF "$SUCCESS_LINE" <<<"$logs"; then
    echo "OK: $image built the runtime HTTP client"
    exit 0
  fi
  running="$(docker inspect --format '{{.State.Running}}' "$container")"
  if [ "$running" != "true" ] || [ "$SECONDS" -ge "$deadline" ]; then
    break
  fi
  sleep 1
done

# The container can print its last lines between the read above and the exit
# check, so read the full output once more before reporting it.
logs="$(docker logs "$container" 2>&1)"
echo "FAIL: $image did not build the runtime HTTP client" >&2
if grep -qF "$CA_FAILURE_LINE" <<<"$logs"; then
  echo "The image has no system CA certificates. Install ca-certificates in the runtime stage of runtime/Dockerfile." >&2
fi
echo "--- container output ---" >&2
echo "$logs" >&2
exit 1
