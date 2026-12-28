#!/usr/bin/env bash
# Ubuntu on OrbStack may require a privileged Docker socket, while the build
# directory and kubeconfig should remain owned by the original user.
ENGINE=()
if ! docker info >/dev/null 2>&1; then
  sudo -n docker info >/dev/null
  ENGINE=(sudo -n)
fi
docker_local() {
  "${ENGINE[@]}" docker "$@"
}
