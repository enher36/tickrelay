"""Python 3 standard-library client for TickRelay and signed webhook verifier."""

import argparse
import gzip
import hashlib
import hmac
import json
import os
import secrets
import time
import urllib.error
import urllib.parse
import urllib.request


def signature(secret, method, path, raw_query, timestamp, nonce, body):
    """Sign the exact escaped path, raw query, and bytes sent on the wire."""
    canonical = "\n".join(
        (method.upper(), path, raw_query, timestamp, nonce, hashlib.sha256(body).hexdigest())
    )
    return hmac.new(secret.encode("utf-8"), canonical.encode("utf-8"), hashlib.sha256).hexdigest()


def verify_webhook(secret, max_skew, method, request_target, headers, wire_body):
    """Verify a webhook before decompressing it. Use a replay cache in the receiver."""
    headers = {name.lower(): value for name, value in headers.items()}
    timestamp = headers.get("x-timestamp", "")
    nonce = headers.get("x-nonce", "")
    supplied = headers.get("x-signature", "")
    try:
        signed_at = int(timestamp)
        signature_bytes = bytes.fromhex(supplied)
    except ValueError as exc:
        raise ValueError("invalid webhook signature") from exc
    if (
        not secret or max_skew <= 0 or not nonce.strip() or len(nonce) > 256
        or len(signature_bytes) != 32 or abs(int(time.time()) - signed_at) > max_skew
    ):
        raise ValueError("invalid webhook signature")

    target = urllib.parse.urlsplit(request_target)
    expected = signature(
        secret, method, target.path or "/", target.query, timestamp, nonce, wire_body
    )
    if not hmac.compare_digest(signature_bytes, bytes.fromhex(expected)):
        raise ValueError("invalid webhook signature")
    encoding = headers.get("content-encoding", "").lower()
    if encoding == "gzip":
        return gzip.decompress(wire_body)
    if encoding not in ("", "identity"):
        raise ValueError("unsupported webhook content encoding")
    return wire_body


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class Client:
    def __init__(self, base_url, api_key="", hmac_secret="", timeout=15):
        parsed = urllib.parse.urlsplit(base_url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.query or parsed.fragment:
            raise ValueError("base_url must be an HTTP(S) base URL")
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.hmac_secret = hmac_secret
        self.timeout = timeout
        self.opener = urllib.request.build_opener(_NoRedirect())

    def request(self, method, path, params=None, body=b"", headers=None, raw_query=""):
        """Use params for REST or raw_query to preserve an exchange's exact query."""
        if params is not None and raw_query:
            raise ValueError("specify params or raw_query")
        if not path.startswith("/") or "?" in path or "#" in path:
            raise ValueError("path must be an escaped request path")
        query = urllib.parse.urlencode(params, doseq=True) if params is not None else raw_query
        url = self.base_url + path + ("?" + query if query else "")
        target = urllib.parse.urlsplit(url)
        method = method.upper()
        headers = dict(headers or {})
        if self.api_key:
            headers["X-API-Key"] = self.api_key
        if self.hmac_secret:
            timestamp, nonce = str(int(time.time())), secrets.token_hex(16)
            headers.update({
                "X-Timestamp": timestamp,
                "X-Nonce": nonce,
                "X-Signature": signature(
                    self.hmac_secret, method, target.path, target.query, timestamp, nonce, body
                ),
            })
        req = urllib.request.Request(url, data=body or None, headers=headers, method=method)
        try:
            with self.opener.open(req, timeout=self.timeout) as response:
                return response.status, response.headers, response.read()
        except urllib.error.HTTPError as error:
            with error:
                return error.code, error.headers, error.read()

    def ticker(self, exchange, symbol, market="spot", nocache=False):
        params = {"exchange": exchange, "symbol": symbol, "market": market}
        if nocache:
            params["nocache"] = "true"
        status, _, body = self.request("GET", "/api/v1/market/ticker", params)
        if status != 200:
            raise RuntimeError("gateway HTTP {}: {}".format(status, body.decode(errors="replace")))
        return json.loads(body)


def main():
    parser = argparse.ArgumentParser(description="Query a ticker from TickRelay")
    parser.add_argument("--base-url", default=os.getenv("TICKRELAY_BASE_URL", "http://127.0.0.1:8080"))
    parser.add_argument("--exchange", default="binance", help="exchange name or all")
    parser.add_argument("--symbol", default="BTC-USDT")
    parser.add_argument("--market", default="spot", choices=("spot", "perp"))
    parser.add_argument("--nocache", action="store_true")
    args = parser.parse_args()
    client = Client(args.base_url, os.getenv("TICKRELAY_API_KEY", ""), os.getenv("TICKRELAY_HMAC_SECRET", ""))
    try:
        print(json.dumps(client.ticker(args.exchange, args.symbol, args.market, args.nocache),
                         indent=2, ensure_ascii=False))
    except (ValueError, RuntimeError, urllib.error.URLError) as exc:
        parser.exit(1, "{}\n".format(exc))


if __name__ == "__main__":
    main()
