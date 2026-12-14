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

readonly version=0.9.0
arch=$(uname -m)
case "$arch" in
  x86_64) checksum=7a1a1bfb3ae3b6feabe9e1d6147a6b34b85bd0339bfd8b0ec11b312dee10d99a ;;
  aarch64) checksum=46b202700ea136066cdaca38180da9ab4e7d7534b3418546de858ae0aee4a1cb ;;
  *) echo "Unsupported cargo-about architecture: $arch" >&2; exit 1 ;;
esac

archive="cargo-about-$version-$arch-unknown-linux-musl"
tarball=$(mktemp)
trap 'rm -f "$tarball"' EXIT
curl -fsSL --retry 5 --retry-all-errors -o "$tarball" \
  "https://github.com/EmbarkStudios/cargo-about/releases/download/$version/$archive.tar.gz"
echo "$checksum  $tarball" | sha256sum -c -
tar -xzf "$tarball" -C "${1:?missing install directory}" --strip-components=1 "$archive/cargo-about"
