#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/docker.sh
[[ $VERSION =~ ^[A-Za-z0-9][A-Za-z0-9_.-]{0,80}$ ]] || { echo 'Invalid VERSION' >&2; exit 1; }
[[ $(go env GOOS) == linux ]] || { echo 'Use a Linux builder.' >&2; exit 1; }
native=$(go env GOARCH)
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
mkdir -p dist
bin/agentctl schema > "$stage/tools.json"
bin/agentctl schema --all > "$stage/tools-all.json"
bin/agentctl openapi > "$stage/openapi.json"
archive() {
  local name=$1
  tar -C "$stage" -czf "$stage/$name.tar.gz" "$name"
  mv "$stage/$name.tar.gz" dist/
  (cd dist && sha256sum "$name.tar.gz" > "$name.tar.gz.sha256")
  printf 'Created dist/%s.tar.gz\n' "$name"
}
collect() {
  local destination=$1
  shift
  tar --exclude='__pycache__' --exclude='*.pyc' --exclude='.DS_Store' \
    --exclude='*.key' --exclude='*.crt' --exclude='*.pem' --exclude='*.kubeconfig' \
    --exclude='.env' --exclude='node_modules' --exclude='website/dist' \
    --exclude='website/.dist-*' -cf - "$@" | tar -C "$destination" -xf -
}
notices() {
  printf 'Go runtime and standard library (%s)\n\n' "$(go env GOVERSION)"
  cat "$(go env GOROOT)/LICENSE"
  CGO_ENABLED=0 go list -mod=readonly -deps \
    -f '{{if and .Module (not .Module.Main)}}{{.Module.Path}} {{.Module.Version}} {{.Module.Dir}}{{end}}' \
    ./cmd/agentcd ./cmd/agentctl | LC_ALL=C sort -u |
    while read -r module version dir; do
      [[ -f "$dir/LICENSE" || -f "$dir/LICENSE.txt" ]] || {
        echo "Missing license for $module $version" >&2
        exit 1
      }
      for file in "$dir"/{LICENSE,LICENSE.*,NOTICE,NOTICE.*}; do
        [[ -f $file ]] || continue
        printf '\n\n--- %s %s (%s) ---\n\n' "$module" "$version" "${file##*/}"
        cat "$file"
      done
    done
}
notices > "$stage/THIRD_PARTY_NOTICES.txt"
package_linux() {
  local arch=$1 tag=$2 name="agentcd-$VERSION-linux-$1"
  local out="$stage/$name"
  mkdir -p "$out"/{bin,images}
  if [[ $arch == "$native" ]]; then
    cp bin/agentcd bin/agentctl "$out/bin/"
  else
    for cmd in agentcd agentctl; do
      CGO_ENABLED=0 GOOS=linux GOARCH=$arch go build -mod=readonly -trimpath \
        -ldflags="-s -w -X main.version=$VERSION" -o "$out/bin/$cmd" "./cmd/$cmd"
    done
  fi
  if [[ $tag != "$IMAGE" ]]; then
    docker_local build -q --platform "linux/$arch" -f deploy/Dockerfile.binary -t "$tag" "$out/bin"
  fi
  [[ $(docker_local image inspect "$tag" --format '{{.Os}}/{{.Architecture}}') == "linux/$arch" ]]
  collect "$out" LICENSE README.md README.zh-CN.md deploy docs examples skills/agentcd-cli skills/agentcd-mcp
  cp "$stage"/{tools,tools-all,openapi}.json "$stage/THIRD_PARTY_NOTICES.txt" "$out/"
  docker_local save "$tag" | gzip -n > "$out/images/agentcd.tar.gz"
  printf '%s\n' "$tag" > "$out/images/image.txt"
  (
    cd "$out"
    find . -type f ! -name SHA256SUMS -print0 | LC_ALL=C sort -z | xargs -0 sha256sum > SHA256SUMS
    sha256sum -c SHA256SUMS --quiet
  )
  archive "$name"
}
if [[ ${1:-native} == all ]]; then
  for arch in arm64 amd64; do
    package_linux "$arch" "$IMAGE-$arch"
  done
  src="agentcd-$VERSION-source"
  mkdir -p "$stage/$src"
  collect "$stage/$src" .dockerignore .gitignore Dockerfile Makefile LICENSE README.md README.zh-CN.md go.mod go.sum \
    api cmd deploy docs examples internal scripts skills test website
  archive "$src"
  bundle="agentcd-$VERSION-skills"
  mkdir -p "$stage/$bundle"
  (cd skills && collect "$stage/$bundle" agentcd-cli agentcd-mcp)
  cp LICENSE "$stage/$bundle/"
  archive "$bundle"
  site="agentcd-$VERSION-website"
  mkdir -p "$stage/$site"
  cp -R website/dist/. "$stage/$site/"
  archive "$site"
  release="agentcd-$VERSION"
  for contract in tools tools-all openapi; do
    mv "$stage/$contract.json" "dist/$release-$contract.json"
  done
  (
    cd dist
    sha256sum "$release"-{linux-amd64,linux-arm64,skills,source,website}.tar.gz \
      "$release"-{openapi,tools,tools-all}.json > "$stage/$release-SHA256SUMS"
    sha256sum -c "$stage/$release-SHA256SUMS" --quiet
    mv "$stage/$release-SHA256SUMS" .
  )
else
  package_linux "$native" "$IMAGE"
fi
