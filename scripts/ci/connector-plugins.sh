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

# Cargo selects packages by name, but writes lib<target name>.so. A [lib]
# name or hyphenated package makes the two names differ.
PLUGINS=$(cargo metadata --format-version 1 --no-deps | jq -r '
    (.workspace_root + "/") as $root
    | .packages[]
    | (.manifest_path | ltrimstr($root)) as $manifest
    | select($manifest | startswith("sinks/") or startswith("sources/"))
    | .name as $package
    | .targets[]
    | select(.kind | index("cdylib"))
    | [.name, $package, $manifest] | @tsv
' | LC_ALL=C sort)

if [[ -z "$PLUGINS" ]]; then
    echo "connector-plugins: no cdylib plugin targets found under sinks/ or sources/" >&2
    exit 1
fi

case "${1:---names}" in
    --names)
        cut -f1 <<<"$PLUGINS"
        ;;
    --package-flags)
        cut -f2 <<<"$PLUGINS" | sed 's/^/-p /' | paste -sd' ' -
        ;;
    --manifests)
        cut -f3 <<<"$PLUGINS"
        ;;
    --manifest-flags)
        cut -f3 <<<"$PLUGINS" | sed 's/^/--manifest /' | paste -sd' ' -
        ;;
    *)
        echo "usage: $0 [--names|--package-flags|--manifests|--manifest-flags]" >&2
        exit 2
        ;;
esac
