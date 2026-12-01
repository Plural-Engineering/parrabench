#!/usr/bin/env python3
import argparse
from dataclasses import dataclass
from gzip import decompress as gunzip
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import re
from shutil import copyfileobj
import signal
import subprocess
from zlib import error as CompressionError


CODEX_STREAM_PATH = "/backend-api/codex/responses"
MODEL_PATHS = frozenset({"/v1/messages", CODEX_STREAM_PATH, f"{CODEX_STREAM_PATH}/compact"})
TOKEN_COUNT_PATH = "/v1/messages/count_tokens"
CONTENT_TYPES = frozenset({
    "application/json", "application/jsonl", "application/octet-stream",
    "application/problem+json", "application/x-ndjson", "text/event-stream",
    "text/html", "text/plain",
})
CONTENT_ENCODINGS = frozenset({"br", "deflate", "gzip", "identity", "zstd"})
NODE_ZSTD_DECODE = """
const fs = require('node:fs');
const zlib = require('node:zlib');
process.stdout.write(zlib.zstdDecompressSync(fs.readFileSync(0)));
"""


def shape_digest(body):
    def shape(value):
        if isinstance(value, dict):
            return {key: shape(child) for key, child in value.items()}
        if isinstance(value, list):
            return [shape(child) for child in value]
        return type(value).__name__

    try:
        if body.startswith(b"\x28\xb5\x2f\xfd"):
            body = subprocess.run(
                ["node", "-e", NODE_ZSTD_DECODE], input=body,
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, check=True, timeout=5,
            ).stdout
        elif body.startswith(b"\x1f\x8b"):
            body = gunzip(body)
        structure = shape(json.loads(body))
        return sha256(json.dumps(structure, sort_keys=True).encode("ascii")).digest()
    except (ValueError, RecursionError, OSError, EOFError, CompressionError, subprocess.SubprocessError):
        return None


def log_event(event, **fields):
    print(json.dumps({"event": event, **fields}), flush=True)


@dataclass(frozen=True)
class Capture:
    sequence: int
    path: str
    status: int
    content_type: str | None
    content_encoding: str | None
    request_bytes: int
    request_shape: bytes | None
    response_file: Path
    response_bytes: int


def load_captures(record_dir):
    captures = []
    for metadata_file in sorted(record_dir.glob("*.metadata.json")):
        prefix = metadata_file.name.removesuffix(".metadata.json")
        if not re.fullmatch(r"[0-9]{8,}-[0-9a-f]{32}", prefix):
            raise ValueError("invalid capture filename")
        metadata = json.loads(metadata_file.read_bytes())
        if not isinstance(metadata, dict):
            raise ValueError("invalid capture metadata")
        sequence = metadata.get("sequence")
        if type(sequence) is not int or sequence != int(prefix.split("-", 1)[0]):
            raise ValueError("invalid capture sequence")
        status = metadata.get("status")
        path = metadata.get("path")
        if type(status) is not int or not 200 <= status <= 599 or path not in MODEL_PATHS:
            raise ValueError("invalid captured response status or path")
        content_type = metadata.get("content_type")
        if content_type is None and path == CODEX_STREAM_PATH and status == 200:
            content_type = "text/event-stream"
        content_encoding = metadata.get("content_encoding")
        if content_type is not None and content_type not in CONTENT_TYPES:
            raise ValueError("invalid captured content type")
        if content_encoding is not None and content_encoding not in CONTENT_ENCODINGS:
            raise ValueError("invalid captured content encoding")

        request = (record_dir / f"{prefix}.request.body").read_bytes()
        response_file = record_dir / f"{prefix}.response.body"
        response_bytes = response_file.stat().st_size
        if metadata.get("request_bytes") != len(request) or metadata.get("response_bytes") != response_bytes:
            raise ValueError("capture size does not match metadata")
        captures.append(Capture(
            sequence, path, status, content_type, content_encoding,
            len(request), shape_digest(request), response_file, response_bytes,
        ))

    captures.sort(key=lambda capture: capture.sequence)
    if not captures:
        raise ValueError("no captures found")
    if any(capture.sequence != index for index, capture in enumerate(captures, 1)):
        raise ValueError("capture sequence must be contiguous from 1")
    return captures


class ReplayServer(HTTPServer):
    def __init__(self, port, captures):
        super().__init__(("127.0.0.1", port), ReplayHandler)
        self.captures = captures
        self.served = 0
        self.extra = 0
        self.rejected = 0
        self.background = 0
        self.model_catalog = 0
        self.token_count = 0
        self.shape_divergences = 0
        self.shape_unavailable = 0
        self.length_divergences = 0
        self.delivery_errors = 0

    def get_request(self):
        client, address = super().get_request()
        client.settimeout(15)
        return client, address

    def handle_error(self, request, client_address):
        self.delivery_errors += 1
        log_event("delivery_error")

    def summary(self):
        log_event(
            "summary", expected=len(self.captures), served=self.served,
            missing=len(self.captures) - self.served,
            missing_sequences=list(range(self.served + 1, len(self.captures) + 1)), extra=self.extra,
            rejected=self.rejected, background=self.background, model_catalog=self.model_catalog,
            token_count=self.token_count,
            shape_divergences=self.shape_divergences, shape_unavailable=self.shape_unavailable,
            length_divergences=self.length_divergences,
            delivery_errors=self.delivery_errors,
        )


class ReplayHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def send_error(self, code, message=None, explain=None):
        self.reject(code, "unsupported_or_invalid_http")

    def reject(self, status, reason, **fields):
        self.server.rejected += 1
        log_event("rejected", status=status, reason=reason, **fields)
        self.reply_error(status, reason)

    def reply_error(self, status, reason):
        body = json.dumps({"error": {"type": reason}}).encode("ascii")
        self.close_connection = True
        try:
            self.send_response_only(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)
        except OSError:
            pass

    def do_GET(self):
        self.background_request()

    def do_HEAD(self):
        self.background_request()

    def background_request(self):
        path = self.path.partition("?")[0]
        if path in MODEL_PATHS or self.headers.get("Upgrade"):
            self.reject(404, "route_mismatch")
            return
        is_catalog = path == "/backend-api/codex/models"
        self.server.background += 1
        self.server.model_catalog += is_catalog
        log_event("background", method=self.command, status=404, model_catalog=is_catalog)
        self.reply_error(404, "not_found")

    def do_POST(self):
        self.close_connection = True
        path = self.path.partition("?")[0]
        if path == TOKEN_COUNT_PATH:
            self.server.background += 1
            self.server.token_count += 1
            log_event("background", method="POST", path=path, status=404)
            self.reply_error(404, "not_found")
            return
        if path not in MODEL_PATHS:
            # Record the route without query parameters. Logs stay with the
            # private recording and never contain headers or request bodies.
            self.reject(404, "route_mismatch", path=path[:180], method=self.command)
            return
        if self.headers.get("Transfer-Encoding") or self.headers.get("Upgrade"):
            self.reject(400, "unsupported_request_framing")
            return
        lengths = self.headers.get_all("Content-Length", ["0"])
        if len(lengths) != 1 or not re.fullmatch(r"[0-9]{1,12}", lengths[0]):
            self.reject(400, "invalid_content_length")
            return

        server = self.server
        if server.served == len(server.captures):
            server.extra += 1
            log_event("extra", path=path, status=409, extra=server.extra)
            self.reply_error(409, "captures_exhausted")
            return
        capture = server.captures[server.served]
        if capture.path != path:
            self.reject(404, "route_mismatch", sequence=capture.sequence, expected_path=capture.path, path=path)
            return

        length = int(lengths[0])
        try:
            request = self.rfile.read(length)
        except OSError:
            self.reject(400, "incomplete_request", sequence=capture.sequence)
            return
        if len(request) != length:
            self.reject(400, "incomplete_request", sequence=capture.sequence)
            return

        try:
            response = capture.response_file.open("rb")
        except OSError:
            self.reject(500, "capture_unavailable", sequence=capture.sequence)
            return
        with response:
            shape = shape_digest(request)
            shape_matches = None
            if shape is not None and capture.request_shape is not None:
                shape_matches = shape == capture.request_shape
            length_matches = length == capture.request_bytes
            server.shape_divergences += shape_matches is False
            server.shape_unavailable += shape_matches is None
            server.length_divergences += not length_matches
            server.served += 1
            log_event(
                "replayed", sequence=capture.sequence, path=path, status=capture.status,
                shape_matches=shape_matches, length_matches=length_matches,
                request_bytes=length, captured_request_bytes=capture.request_bytes,
                remaining=len(server.captures) - server.served,
            )
            try:
                self.send_response_only(capture.status)
                if capture.content_type:
                    self.send_header("Content-Type", capture.content_type)
                if capture.content_encoding:
                    self.send_header("Content-Encoding", capture.content_encoding)
                self.send_header("Content-Length", str(capture.response_bytes))
                self.send_header("Connection", "close")
                self.end_headers()
                copyfileobj(response, self.wfile)
            except OSError:
                server.delivery_errors += 1
                log_event("delivery_error", sequence=capture.sequence)


def handle_sigterm(*_):
    raise KeyboardInterrupt


def main():
    parser = argparse.ArgumentParser(description="Replay local model captures without upstream traffic")
    parser.add_argument("--record-dir", required=True, type=Path)
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()

    try:
        captures = load_captures(args.record_dir)
    except OSError:
        parser.error("unable to read capture files")
    except (TypeError, ValueError):
        parser.error("capture files are incomplete or invalid")

    signal.signal(signal.SIGTERM, handle_sigterm)
    with ReplayServer(args.port, captures) as server:
        log_event("ready", port=server.server_port, expected=len(captures))
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.summary()


if __name__ == "__main__":
    main()
