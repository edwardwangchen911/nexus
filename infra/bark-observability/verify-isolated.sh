#!/bin/sh
# Use a locally available NEXUS engine image. An optional import path holds
# pytest and its pure-Python dependencies for the additional database test.
set -eu

if [ "$#" -lt 1 ] || [ "$#" -gt 2 ]; then
    printf 'Usage: %s ENGINE_IMAGE [PYTEST_DEPS_DIR]\n' "$0" >&2
    exit 2
fi
image=$1
pytest_deps=${2-}
case "$pytest_deps" in
    "") ;;
    /*) ;;
    *) printf 'PYTEST_DEPS_DIR must be absolute\n' >&2; exit 2 ;;
esac

fixture_dir=$(CDPATH='' cd -- "$(dirname -- "$0")/fixture" && pwd)
repo_root=$(CDPATH='' cd -- "$fixture_dir/../../.." && pwd)
architecture=$(docker image inspect "$image" --format '{{.Architecture}}')
proof_dir=$(mktemp -d "${TMPDIR:-/tmp}/nexus-bark-observability.XXXXXXXX")
printf 'Evidence directory %s\n' "$proof_dir"
mkdir "$proof_dir/source"
source_archive="$proof_dir/bark-source.tar.gz"
source_sha=d67924024792e70ad8eb36059951a3403a64b95243640e967847230bb24a68e9

curl --fail --silent --show-error --location --max-time 30 --proto '=https' \
    'https://codeload.github.com/Finb/bark-server/tar.gz/refs/tags/v2.3.5' \
    --output "$source_archive"
printf '%s  %s\n' "$source_sha" "$source_archive" | shasum -a 256 -c
tar -xzf "$source_archive" -C "$proof_dir/source" --strip-components=1
cd "$proof_dir/source"
# A TMPDIR inside a checkout must not redirect git apply into its parent.
export GIT_CEILING_DIRECTORIES="$(CDPATH='' cd -- .. && pwd -P)"
git apply --unidiff-zero --check "$fixture_dir/../upstream-v2.3.5.patch"
git apply --unidiff-zero "$fixture_dir/../upstream-v2.3.5.patch"
if [ "${GOPROXY:-}" != off ]; then go mod download; fi
export CGO_ENABLED=0 GOOS=linux GOARCH="$architecture" GOPROXY=off
go build -mod=readonly -o "$proof_dir/bark-candidate" .
# Use the production transport, a trusted loopback TLS server and no device.
cp "$fixture_dir/apns/nexus_transport_test.go" apns/nexus_transport_test.go
go test -c -mod=readonly -o "$proof_dir/idle.test" \
    apns/nexus_transport.go apns/nexus_transport_test.go
docker run --pull never --rm --network none --entrypoint /idle.test \
    --mount "type=bind,src=$proof_dir/idle.test,dst=/idle.test,readonly" "$image" \
    -test.v -test.timeout=30s > "$proof_dir/idle-proof.log"
cat "$proof_dir/idle-proof.log"

cp "$fixture_dir/apns/transport.go" apns/nexus_fixture_transport.go
cp "$fixture_dir/route_test.go" nexus_fixture_route_test.go

# Upstream tests require real device credentials. Compile only the production
# route files and this fixture test, which substitutes a loopback APNs client.
set --
for file in ./*.go; do
    case "$file" in
        *_test.go) ;;
        *) set -- "$@" "$file" ;;
    esac
done
go test -c -mod=readonly -o "$proof_dir/bark-fixture.test" "$@" ./nexus_fixture_route_test.go

docker run --pull never --rm --network none --entrypoint python \
    --mount "type=bind,src=$repo_root/engine/src,dst=/nexus-source,readonly" \
    --mount "type=bind,src=$fixture_dir/verify.py,dst=/fixture.py,readonly" \
    --mount "type=bind,src=$proof_dir/bark-fixture.test,dst=/bark-fixture.test,readonly" \
    -e PYTHONPATH=/nexus-source -e PYTHONDONTWRITEBYTECODE=1 "$image" \
    -B /fixture.py /bark-fixture.test > "$proof_dir/wire-proof.json"
cat "$proof_dir/wire-proof.json"

if [ -n "$pytest_deps" ]; then
    pg_fixture=$(docker run --pull never --rm -d --network none \
        --label nexus.task=bark-observability-fixture \
        -e POSTGRES_PASSWORD=nexus_bark_fixture postgres:17-alpine)
    trap 'docker stop --time 2 "$pg_fixture" >/dev/null 2>&1 || true' EXIT
    attempt=0
    until docker exec "$pg_fixture" pg_isready -h 127.0.0.1 -U postgres >/dev/null; do
        attempt=$((attempt + 1))
        [ "$attempt" -lt 40 ] || exit 1
        sleep 0.25
    done
    docker run --pull never --rm --network "container:$pg_fixture" --entrypoint python \
        -w /nexus/engine \
        --mount "type=bind,src=$repo_root/engine,dst=/nexus/engine,readonly" \
        --mount "type=bind,src=$repo_root/contracts,dst=/nexus/contracts,readonly" \
        --mount "type=bind,src=$repo_root/docs,dst=/nexus/docs,readonly" \
        --mount "type=bind,src=$fixture_dir,dst=/nexus/infra/bark-observability/fixture,readonly" \
        --mount "type=bind,src=$proof_dir/bark-fixture.test,dst=/bark-fixture.test,readonly" \
        --mount "type=bind,src=$pytest_deps,dst=/test-deps,readonly" \
        -e NEXUS_BARK_FIXTURE_BINARY=/bark-fixture.test \
        -e PYTHONDONTWRITEBYTECODE=1 \
        -e PYTHONPATH=/nexus/engine/src:/nexus/engine/tests:/nexus/infra/bark-observability/fixture:/test-deps \
        -e DATABASE_URL=postgresql+asyncpg://postgres:nexus_bark_fixture@127.0.0.1:5432/postgres \
        "$image" -B -m pytest -q -s -p no:cacheprovider -p integration.conftest \
        /nexus/infra/bark-observability/fixture/test_worker.py > "$proof_dir/durable-once.log"
    cat "$proof_dir/durable-once.log"
fi
