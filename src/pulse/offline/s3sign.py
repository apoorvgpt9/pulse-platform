"""A minimal AWS Signature Version 4 signer for the two S3 calls PULSE's lake set-up needs (create a bucket).

The services image is slim (no pyarrow, no boto: infra/images/python/requirements.txt), yet its bootstrap Job
creates the lake's bucket at Tier B; httpx plus this signer is enough. Tested against AWS's published SigV4
example (tests/unit/offline/test_s3sign.py) and against RustFS.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import hmac
from urllib.parse import urlsplit

import httpx

EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()


def _hmac(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode(), hashlib.sha256).digest()


def signature(*, method: str, path: str, query: str, headers: dict[str, str], payload_sha256: str, region: str,
              service: str, secret_key: str, amz_date: str) -> tuple[str, str]:  # fmt: skip
    """Return (signed_headers, signature) for a request whose headers are already final (lower-case names)."""
    names = sorted(headers)
    canonical_headers = "".join(f"{n}:{' '.join(headers[n].split())}\n" for n in names)
    signed = ";".join(names)
    canonical = "\n".join([method, path, query, canonical_headers, signed, payload_sha256])
    scope = f"{amz_date[:8]}/{region}/{service}/aws4_request"
    to_sign = "\n".join(["AWS4-HMAC-SHA256", amz_date, scope, hashlib.sha256(canonical.encode()).hexdigest()])
    key = _hmac(_hmac(_hmac(_hmac(f"AWS4{secret_key}".encode(), amz_date[:8]), region), service), "aws4_request")
    return signed, hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()


def create_bucket(endpoint: str, bucket: str, *, access_key: str, secret_key: str, region: str,
                  timeout: float = 30.0) -> int:  # fmt: skip
    """PUT a bucket (path style). Returns the HTTP status; 200 (created) and 409 (already ours) are both fine."""
    url = f"{endpoint.rstrip('/')}/{bucket}"
    parts = urlsplit(url)
    amz_date = dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%SZ")
    headers = {"host": parts.netloc, "x-amz-content-sha256": EMPTY_SHA256, "x-amz-date": amz_date}
    signed, sig = signature(method="PUT", path=parts.path, query="", headers=headers, payload_sha256=EMPTY_SHA256,
                            region=region, service="s3", secret_key=secret_key, amz_date=amz_date)  # fmt: skip
    auth = (f"AWS4-HMAC-SHA256 Credential={access_key}/{amz_date[:8]}/{region}/s3/aws4_request, "
            f"SignedHeaders={signed}, Signature={sig}")  # fmt: skip
    r = httpx.put(url, headers={**headers, "authorization": auth}, timeout=timeout)
    return r.status_code
