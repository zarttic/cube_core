#!/usr/bin/env python3
"""Private HTTPS + bearer-auth + pinned-session proxy for the Ray Jobs API.

Forwards only /api/* to the fixed cube-ray-next head dashboard and verifies
before every forwarded request that the upstream is still the expected Ray
2.55 incarnation.  No redirects, proxies, request bodies or tokens are logged.
"""
from __future__ import annotations

import argparse
import hmac
import http.client
import json
import re
import socket
import ssl
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

MAX_BODY_BYTES = 64 * 1024 * 1024
HOP_BY_HOP = {
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailer", "transfer-encoding", "upgrade", "content-length",
}
TOKEN_RE = re.compile(r"[!-~]{24,1024}")


def read_token(path: str) -> str:
    with open(path, "r", encoding="ascii") as stream:
        token = stream.read().strip()
    if not TOKEN_RE.fullmatch(token):
        raise RuntimeError("bearer token file must contain 24..1024 printable ASCII characters")
    return token


def fetch_version(host: str, port: int, timeout: float = 2.0) -> dict:
    conn = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        conn.request("GET", "/api/version")
        response = conn.getresponse()
        body = response.read(2 * 1024 * 1024)
        if response.status != 200:
            raise RuntimeError(f"upstream /api/version returned {response.status}")
        data = json.loads(body.decode("utf-8"))
        if not isinstance(data, dict):
            raise RuntimeError("upstream /api/version returned non-object")
        return data
    finally:
        conn.close()


class ProxyServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, handler, *, upstream_host: str, upstream_port: int,
                 token: str, expected_session: str, expected_major: str):
        super().__init__(address, handler)
        self.upstream_host = upstream_host
        self.upstream_port = upstream_port
        self.token = token
        self.expected_session = expected_session
        self.expected_major = expected_major
        self._session_lock = threading.Lock()

    def verify_session(self) -> bool:
        if not self.expected_session:
            return True
        # Serialize the tiny version probe; this also avoids racing a head restart.
        with self._session_lock:
            try:
                data = fetch_version(self.upstream_host, self.upstream_port)
            except Exception:
                return False
        version = data.get("ray_version")
        session = data.get("session_name")
        return (
            isinstance(version, str) and version.startswith(self.expected_major + ".")
            and session == self.expected_session
        )


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "cube-ray-jobs-proxy"
    sys_version = ""

    def log_message(self, fmt, *args):  # pragma: no cover - operational log
        return

    def _log(self, status: int) -> None:
        path = urlsplit(self.path).path
        if not any(ch.isspace() or ord(ch) < 32 for ch in path):
            sys.stderr.write(f"ray-jobs-proxy {self.command} {path} -> {status}\n")
            sys.stderr.flush()

    def _send_json(self, status: int, payload: dict) -> None:
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)
        self._log(status)

    def _authorized(self) -> bool:
        header = self.headers.get("Authorization", "")
        expected = "Bearer " + self.server.token
        return hmac.compare_digest(header.encode("utf-8"), expected.encode("utf-8"))

    def _read_body(self) -> bytes | None:
        length_text = self.headers.get("Content-Length")
        if length_text is None:
            if self.command in ("POST", "PUT", "PATCH"):
                if self.headers.get("Transfer-Encoding"):
                    return None
                return b""
            return b""
        try:
            length = int(length_text)
        except ValueError:
            return None
        if length < 0 or length > MAX_BODY_BYTES:
            return None
        return self.rfile.read(length) if length else b""

    def _proxy(self) -> None:
        parsed = urlsplit(self.path)
        if self.command == "GET" and parsed.path == "/healthz":
            self._send_json(200, {"ok": True, "service": "cube-ray-jobs-proxy"})
            return
        if (
            parsed.scheme or parsed.netloc
            or not parsed.path.startswith("/api/")
            or "\\" in self.path
            or any(ord(ch) < 32 for ch in self.path)
        ):
            self._send_json(404, {"error": "not_found"})
            return
        if not self._authorized():
            self._send_json(401, {"error": "unauthorized"})
            return
        body = self._read_body()
        if body is None:
            self._send_json(400, {"error": "invalid_request_body"})
            return
        if not self.server.verify_session():
            self._send_json(503, {"error": "ray_session_mismatch"})
            return

        headers = {}
        for name, value in self.headers.items():
            lower = name.lower()
            if lower in HOP_BY_HOP or lower in {"host", "authorization", "proxy-connection"}:
                continue
            headers[name] = value
        headers["Host"] = f"{self.server.upstream_host}:{self.server.upstream_port}"
        headers["Connection"] = "close"
        if body or self.command in ("POST", "PUT", "PATCH"):
            headers["Content-Length"] = str(len(body))

        conn = http.client.HTTPConnection(
            self.server.upstream_host, self.server.upstream_port, timeout=10.0,
        )
        try:
            conn.request(self.command, self.path, body=body or None, headers=headers)
            response = conn.getresponse()
            payload = response.read()
            self.send_response(response.status, response.reason)
            for name, value in response.getheaders():
                if name.lower() in HOP_BY_HOP or name.lower() == "content-length":
                    continue
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(payload)
            self._log(response.status)
        except (socket.timeout, TimeoutError):
            self._send_json(504, {"error": "upstream_timeout"})
        except (http.client.HTTPException, OSError):
            self._send_json(502, {"error": "upstream_unavailable"})
        finally:
            conn.close()

    do_GET = _proxy
    do_HEAD = _proxy
    do_POST = _proxy
    do_PUT = _proxy
    do_PATCH = _proxy
    do_DELETE = _proxy


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--listen-host", default="0.0.0.0")
    parser.add_argument("--listen-port", type=int, default=8443)
    parser.add_argument("--upstream-host", required=True)
    parser.add_argument("--upstream-port", type=int, default=8265)
    parser.add_argument("--tls-cert", required=True)
    parser.add_argument("--tls-key", required=True)
    parser.add_argument("--token-file", required=True)
    parser.add_argument("--expected-session", default="")
    parser.add_argument("--expected-ray-major", default="2.55")
    args = parser.parse_args(argv)

    token = read_token(args.token_file)
    if args.expected_session and not re.fullmatch(r"session_[A-Za-z0-9_-]{3,192}", args.expected_session):
        raise RuntimeError("expected session must be a Ray session name")
    if not re.fullmatch(r"\d+\.\d+", args.expected_ray_major):
        raise RuntimeError("expected Ray major must look like 2.55")

    # Fail fast at startup if the upstream is not the pinned Ray 2.55 session.
    for _ in range(30):
        try:
            data = fetch_version(args.upstream_host, args.upstream_port)
            if (
                str(data.get("ray_version", "")).startswith(args.expected_ray_major + ".")
                and (not args.expected_session or data.get("session_name") == args.expected_session)
            ):
                break
        except Exception:
            pass
        time.sleep(1.0)
    else:
        raise RuntimeError("upstream Ray version/session did not match before startup")

    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.load_cert_chain(certfile=args.tls_cert, keyfile=args.tls_key)

    server = ProxyServer(
        (args.listen_host, args.listen_port), Handler,
        upstream_host=args.upstream_host, upstream_port=args.upstream_port,
        token=token, expected_session=args.expected_session,
        expected_major=args.expected_ray_major,
    )
    server.socket = context.wrap_socket(server.socket, server_side=True)
    sys.stderr.write(
        f"ray-jobs-proxy listening on https://{args.listen_host}:{args.listen_port} "
        f"-> {args.upstream_host}:{args.upstream_port} session={args.expected_session}\n"
    )
    sys.stderr.flush()
    try:
        server.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
