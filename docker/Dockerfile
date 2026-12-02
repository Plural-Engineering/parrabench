FROM node:22-trixie-slim@sha256:f0960f8dc047f358e3fb428f36ccba21732194fa5f0cac849f401e63e62fb9e6
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates git less python3 python3-pytest ripgrep zsh sed && rm -rf /var/lib/apt/lists/*
RUN npm install -g --no-audit --no-fund @anthropic-ai/claude-code@2.1.332 @openai/codex@0.153.4
RUN mkdir -m 700 /recording /root/.codex
WORKDIR /benchmark
COPY src/benchmark.py src/record_proxy.py src/replay_proxy.py src/tasks.py src/telemetry.py ./
COPY src/claude_worker_hook.py ./
COPY docker/claude-managed-settings.json /etc/claude-code/managed-settings.json
ENTRYPOINT ["python3", "-B", "/benchmark/benchmark.py"]
