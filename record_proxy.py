#!/usr/bin/env python3
import argparse
from hmac import compare_digest
import http.client
import json
import os
import re
import stat
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import count
from pathlib import Path
from threading import Lock
from urllib.parse import urlsplit
from uuid import uuid4


MODEL_PATHS = {
    "api.anthropic.com": frozenset({"/v1/messages"}),
    "chatgpt.com": frozenset({
        "/backend-api/codex/responses",
        "/backend-api/codex/responses/compact",
    }),
}
HOP_HEADERS = frozenset({
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "proxy-connection", "te", "trailer", "transfer-encoding", "upgrade",
})
USAGE_HEADERS = frozenset({
    "anthropic-ratelimit-requests-limit", "anthropic-ratelimit-requests-remaining",
    "anthropic-ratelimit-tokens-limit", "anthropic-ratelimit-tokens-remaining",
    "anthropic-ratelimit-input-tokens-limit", "anthropic-ratelimit-input-tokens-remaining",
    "anthropic-ratelimit-output-tokens-limit", "anthropic-ratelimit-output-tokens-remaining",
    "anthropic-ratelimit-unified-reset", "anthropic-ratelimit-unified-overage-reset",
    "anthropic-ratelimit-unified-5h-reset", "anthropic-ratelimit-unified-7d-reset",
    "anthropic-ratelimit-unified-5h-utilization", "anthropic-ratelimit-unified-7d-utilization",
    "retry-after", "x-codex-primary-used-percent", "x-codex-secondary-used-percent",
    "x-codex-primary-window-minutes", "x-codex-secondary-window-minutes",
    "x-codex-primary-reset-after-seconds", "x-codex-secondary-reset-after-seconds",
})
USAGE_STATUS_HEADERS = frozenset({
    "anthropic-ratelimit-unified-status", "anthropic-ratelimit-unified-overage-status",
    "anthropic-ratelimit-unified-5h-status", "anthropic-ratelimit-unified-7d-status",
})
USAGE_STATUS_VALUES = frozenset({"allowed", "allowed_warning", "rejected"})
CONTENT_TYPES = frozenset({
    "application/json", "application/jsonl", "application/octet-stream",
    "application/problem+json", "application/x-ndjson", "text/event-stream",
    "text/html", "text/plain",
})
REQUEST_HEADERS = frozenset({
    "accept", "anthropic-beta", "anthropic-version", "content-encoding",
    "content-type", "user-agent", "x-app", "originator",
})
RESPONSE_HEADERS = USAGE_HEADERS | USAGE_STATUS_HEADERS | {
    "content-type", "content-encoding", "content-length",
}
RELAY_HEADER = "X-Benchmark-Relay"
FORWARDED_CALLS = Path("/tmp/swarm-forwarded-calls")


def verify_capture_count(bundle, forwarded):
    streams = bundle / "streams"
    captures = [{path.with_suffix("").with_suffix("").relative_to(streams)
                 for path in streams.rglob(pattern)}
                for pattern in ("*.metadata.json", "*.request.body", "*.response.body")]
    if len(captures[0]) != forwarded or not (captures[0] == captures[1] == captures[2]):
        raise ValueError("Forwarded model calls do not match complete captures")


def forwarded_headers(headers):
    connection_headers = {
        item.strip().lower()
        for value in headers.get_all("Connection", [])
        for item in value.split(",")
    }
    excluded = HOP_HEADERS | connection_headers | {"host"}
    return [(name, value) for name, value in headers.items() if name.lower() not in excluded]


def usage_headers(headers):
    return {
        name.lower(): value
        for name, value in headers.items()
        if (
            name.lower() in USAGE_HEADERS and re.fullmatch(r"[0-9]{1,12}(?:\.[0-9]{1,6})?", value)
        ) or (
            name.lower() in USAGE_STATUS_HEADERS and value in USAGE_STATUS_VALUES
        )
    }


def create_private_file(path):
    return os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb")


class ProxyServer(ThreadingHTTPServer):
    def __init__(self, port, provider, record_dir, relay=None, credentials=None, forwarded_calls=None):
        super().__init__(("0.0.0.0" if credentials else "127.0.0.1", port), ProxyHandler)
        self.provider = provider
        self.record_dir = record_dir
        self.relay = relay
        self.credentials = credentials
        self.forwarded_calls = forwarded_calls
        self.relay_key = os.environ["BENCHMARK_RELAY_KEY"]
        self.model_sequence = count(1)
        self.non_model_count = count(1)
        self.counter_lock = Lock()


class ProxyHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        # BaseHTTPRequestHandler's error messages can include client request data.
        pass

    def do_POST(self):
        self.proxy()

    def do_GET(self):
        self.proxy()

    def do_HEAD(self):
        self.proxy()

    def proxy(self):
        self.close_connection = True
        if self.headers.get("Upgrade"):
            self.send_error(501, "Protocol upgrades are unsupported")
            return
        if self.headers.get("Transfer-Encoding"):
            self.send_error(501, "Chunked requests are unsupported")
            return
        try:
            path = urlsplit(self.path)
            lengths = self.headers.get_all("Content-Length", ["0"])
            if not self.path.startswith("/") or path.netloc or path.fragment:
                raise ValueError
            if len(lengths) != 1 or not re.fullmatch(r"[0-9]{1,12}", lengths[0]):
                raise ValueError
            length = int(lengths[0])
        except ValueError:
            self.send_error(400, "Invalid request")
            return

        model_path = path.path if self.command == "POST" and path.path in MODEL_PATHS[self.server.provider] else None
        if self.server.credentials:
            key = self.headers.get(RELAY_HEADER, "")
            if not compare_digest(key.encode(), self.server.relay_key.encode()):
                self.send_error(403)
                return
            if not model_path or path.query not in ("", "beta=true"):
                self.send_error(404)
                return
            upstream = http.client.HTTPSConnection(self.server.provider, timeout=120)
        else:
            upstream = http.client.HTTPConnection(self.server.relay, timeout=120)
        with self.server.counter_lock:
            if model_path and self.server.record_dir:
                sequence = next(self.server.model_sequence)
                record_id = f"{sequence:08d}-{uuid4().hex}"
            else:
                record_id = None
                print(json.dumps({
                    "request": "non-model",
                    "method": self.command,
                    "non_model_count": next(self.server.non_model_count),
                }), flush=True)
        request_bytes = 0
        response_bytes = 0
        status = 502
        response_started = False
        usage = {}
        content_type = None
        content_encoding = None
        request_encoding = self.headers.get("Content-Encoding", "identity").strip().lower()
        recording = None
        try:
            if record_id:
                recording = create_private_file(self.server.record_dir / f"{record_id}.response.body")
            body = self.rfile.read(length)
            request_bytes = len(body)
            if record_id:
                with create_private_file(self.server.record_dir / f"{record_id}.request.body") as request_file:
                    request_file.write(body)
            if len(body) != length:
                status = 400
                self.send_error(status, "Incomplete request")
                return

            upstream.putrequest(self.command, self.path, skip_accept_encoding=True)
            for name, value in forwarded_headers(self.headers):
                if name.lower() in REQUEST_HEADERS:
                    upstream.putheader(name, value)
            if self.server.credentials:
                for name, value in self.server.credentials.items():
                    upstream.putheader(name, value)
            else:
                upstream.putheader(RELAY_HEADER, self.server.relay_key)
            upstream.putheader("Accept-Encoding", "identity")
            if self.command == "POST" or length:
                upstream.putheader("Content-Length", str(length))
            upstream.endheaders(body)
            if self.server.forwarded_calls is not None:
                with self.server.forwarded_calls.open("ab", buffering=0) as count_file:
                    count_file.write(b"1")
            with upstream.getresponse() as response:
                status = response.status
                usage = usage_headers(response.headers)
                media_type = response.headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
                encoding = response.headers.get("Content-Encoding", "").strip().lower()
                if media_type in CONTENT_TYPES:
                    content_type = media_type
                if encoding:
                    content_encoding = encoding
                response_started = True
                self.send_response_only(status)
                for name, value in forwarded_headers(response.headers):
                    if name.lower() in RESPONSE_HEADERS:
                        self.send_header(name, value)
                self.send_header("Connection", "close")
                self.end_headers()

                while chunk := response.read1(65536):
                    if recording is not None:
                        recording.write(chunk)
                    response_bytes += len(chunk)
                    self.wfile.write(chunk)
        except (OSError, ValueError, http.client.HTTPException):
            if not response_started:
                self.send_error(502, "Upstream request failed")
        finally:
            upstream.close()
            if recording is not None:
                recording.close()
            if record_id:
                metadata = json.dumps({
                    "sequence": sequence,
                    "path": model_path,
                    "status": status,
                    "content_type": content_type,
                    "content_encoding": content_encoding,
                    "request_encoding": request_encoding,
                    "request_bytes": request_bytes,
                    "response_bytes": response_bytes,
                    "usage_limits": usage,
                })
                try:
                    with create_private_file(self.server.record_dir / f"{record_id}.metadata.json") as recording:
                        recording.write(metadata.encode("ascii") + b"\n")
                except OSError:
                    pass
                with self.server.counter_lock:
                    print(metadata, flush=True)


def credentials_for(provider):
    if provider == "api.anthropic.com":
        token = os.environ["CLAUDE_CODE_OAUTH_TOKEN"]
        return {"Authorization": "Bearer " + token}
    auth = json.loads((Path.home() / ".codex" / "auth.json").read_text())
    tokens = auth["tokens"]
    headers = {"Authorization": "Bearer " + tokens["access_token"]}
    if account := tokens.get("account_id"):
        headers["ChatGPT-Account-ID"] = account
    return headers


def main():
    parser = argparse.ArgumentParser(description="Record model HTTP request and response bodies on loopback")
    parser.add_argument("--origin", required=True, choices=[f"https://{host}" for host in MODEL_PATHS])
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--record-dir", type=Path)
    modes.add_argument("--broker", action="store_true")
    modes.add_argument("--scan", type=Path, metavar="BUNDLE")
    parser.add_argument("--relay")
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()

    provider = urlsplit(args.origin).hostname
    if args.scan:
        from benchmark import codex_secrets, scan_recording
        if provider == "api.anthropic.com":
            secrets = [os.environ["CLAUDE_CODE_OAUTH_TOKEN"].encode()]
        else:
            auth = Path.home() / ".codex" / "auth.json"
            secrets = list(codex_secrets(json.loads(auth.read_text())))
        path = args.scan / "result.json"
        if not secrets or not stat.S_ISREG(path.lstat().st_mode):
            parser.error("Cannot scan recording")
        scan_recording(args.scan, json.loads(path.read_text()), secrets)
        verify_capture_count(args.scan, FORWARDED_CALLS.stat().st_size)
        print("capture-count-verified")
        return
    credentials = None
    if args.broker:
        credentials = credentials_for(provider)
        with create_private_file(FORWARDED_CALLS):
            pass
    else:
        if not args.relay:
            parser.error("--record-dir requires --relay")
        args.record_dir.mkdir(mode=0o700, exist_ok=True)
        directory_stat = args.record_dir.lstat()
        if (
            not stat.S_ISDIR(directory_stat.st_mode)
            or stat.S_IMODE(directory_stat.st_mode) != 0o700
            or directory_stat.st_uid != os.getuid()
        ):
            parser.error("--record-dir must be owned by the current user and have mode 0700")

    with ProxyServer(args.port, provider, args.record_dir, args.relay, credentials,
                     FORWARDED_CALLS if args.broker else None) as server:
        print(json.dumps({"event": "ready", "port": server.server_port}), flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
