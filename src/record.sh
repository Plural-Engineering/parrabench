#!/bin/sh
set -eu
umask 077

if [ "$#" -ne 2 ]; then
    echo "Usage: $0 claude|codex PREPARED_BUNDLE_DIRECTORY" >&2
    exit 2
fi
cli=$1
code_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
bundle=$(CDPATH= cd -- "$2" && pwd)
image=${BENCHMARK_IMAGE:-swarm-benchmark:recording-count}
if [ -e "$bundle/streams" ] || [ -e "$bundle/logs" ]; then
    echo "Prepare a fresh bundle for each recording" >&2
    exit 2
fi

case "$cli" in
    claude)
        if [ -z "${CLAUDE_CODE_OAUTH_TOKEN:-}" ]; then
            echo "Set CLAUDE_CODE_OAUTH_TOKEN from Claude Code setup-token" >&2
            exit 2
        fi
        set -- --env CLAUDE_CODE_OAUTH_TOKEN
        origin=https://api.anthropic.com
        ;;
    codex)
        if [ -z "${BENCHMARK_CODEX_AUTH_FILE:-}" ] || [ ! -f "$BENCHMARK_CODEX_AUTH_FILE" ]; then
            echo "Set BENCHMARK_CODEX_AUTH_FILE to the Codex subscription auth.json" >&2
            exit 2
        fi
        set -- --mount "type=bind,source=$BENCHMARK_CODEX_AUTH_FILE,target=/root/.codex/auth.json,readonly"
        origin=https://chatgpt.com
        ;;
    *) echo "Unknown CLI $cli" >&2; exit 2 ;;
esac

if ! docker image inspect "$image" >/dev/null 2>&1; then
    docker build -f "$code_dir/../docker/Dockerfile" -t "$image" "$code_dir/.."
fi
image_id=$(docker image inspect --format '{{.Id}}' "$image")
image_platform=$(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$image")
engine_arch=$(docker info --format '{{.Architecture}}')
runtime=$(docker info --format 'Docker / {{.OperatingSystem}}')
storage=${BENCHMARK_STORAGE:-$(docker info --format '{{.Driver}}')}
machine=${BENCHMARK_MACHINE:-}
if [ "$(uname -s)" = Darwin ]; then
    runtime="$runtime / Mac VM"
    if [ -z "$machine" ]; then machine=$(sysctl -n hw.model); fi
fi
container= broker= private_net= outbound_net=
staging=$(mktemp -d "$bundle/.recording.XXXXXXXX")
trap '
    for id in "$container" "$broker"; do
        if [ -n "$id" ]; then docker rm -f "$id" >/dev/null 2>&1 || true; fi
    done
    for id in "$private_net" "$outbound_net"; do
        if [ -n "$id" ]; then docker network rm "$id" >/dev/null 2>&1 || true; fi
    done
    rm -rf "$staging"
' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

instance=$(python3 -B -c 'import secrets; print(secrets.token_hex(8))')
BENCHMARK_RELAY_KEY=$(python3 -B -c 'import secrets; print(secrets.token_hex(32))')
export BENCHMARK_RELAY_KEY
private_net=$(docker network create --internal --ipv6=false --opt com.docker.network.bridge.gateway_mode_ipv4=isolated "swarm-worker-$instance")
outbound_net=$(docker network create --ipv6=false "swarm-recorder-$instance")
mkdir "$staging/scan"
broker=$(docker create --platform "$image_platform" --network "$outbound_net" \
    --cap-drop ALL --security-opt no-new-privileges --pids-limit 256 --memory 512m \
    --sysctl net.ipv4.ip_forward=0 --env BENCHMARK_RELAY_KEY \
    --mount "type=bind,source=$staging/scan,target=/scan,readonly" \
    "$@" --entrypoint python3 "$image_id" -B /benchmark/record_proxy.py --broker --origin "$origin")
docker network connect --alias swarm-recorder "$private_net" "$broker"
docker start "$broker" >/dev/null

container=$(docker create --platform "$image_platform" --network "$private_net" \
    --cgroupns private --cap-drop ALL --security-opt no-new-privileges --pids-limit 256 --memory 4g \
    --env BENCHMARK_RELAY_KEY --env BENCHMARK_RECORD_RELAY=swarm-recorder:8765 \
    --env "BENCHMARK_ENGINE_ARCH=$engine_arch" --env "BENCHMARK_RUNTIME=$runtime" \
    --env "BENCHMARK_STORAGE=$storage" --env "BENCHMARK_MACHINE=$machine" \
    --env BENCHMARK_EMULATED --env "BENCHMARK_RECORD_IMAGE=$image_id" "$image_id" \
    record /recording --cli "$cli" --work /work/swarm)

# Docker may preserve the host owner when copying into the Docker VM.
# These upstream files are public. Keep the staging directory itself private.
cp "$bundle/base.tar" "$staging/base.tar"
cp -R "$bundle/upstream-tests" "$staging/upstream-tests"
chmod 644 "$staging/base.tar" "$staging/upstream-tests/"*.py
chmod 755 "$staging/upstream-tests"
docker cp "$staging/base.tar" "$container:/recording/base.tar"
docker cp "$staging/upstream-tests" "$container:/recording/upstream-tests"

docker start -a "$container"
docker network disconnect "$private_net" "$broker"
cp "$bundle/base.tar" "$staging/scan/base.tar"
cp -R "$bundle/upstream-tests" "$staging/scan/upstream-tests"
for name in workload.json streams logs resource-samples.jsonl result.json; do
    docker cp "$container:/recording/$name" "$staging/scan/$name"
done
scan_status=$(docker exec "$broker" python3 -B /benchmark/record_proxy.py --scan /scan --origin "$origin")
if [ "$scan_status" != capture-count-verified ]; then
    echo "Recorder image did not verify the capture count" >&2
    exit 1
fi
python3 -B -c 'import json, sys
from pathlib import Path
root = Path(sys.argv[1])
result = json.loads((root / "result.json").read_text())
if result.get("record_image") != sys.argv[2] or result.get("network_mode") != "internal-recorder":
    sys.exit("Recording was not made by the isolated worker")
result["credential_scan"] = "exact-bytes-v1"
(root / "manifest.json").write_text(json.dumps(result, indent=2) + "\n")' "$staging/scan" "$image_id"
for name in workload.json streams logs resource-samples.jsonl result.json manifest.json; do
    mv "$staging/scan/$name" "$bundle/$name"
done
