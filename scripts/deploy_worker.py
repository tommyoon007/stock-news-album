#!/usr/bin/env python3
"""stock-news-album-api — Cloudflare Worker direct upload 스크립트.

Usage:
  CLOUDFLARE_API_TOKEN=... python3 scripts/deploy_worker.py [--no-cron]

- worker/index.js 를 모듈 워커로 직접 업로드 (wrangler 없이 Cloudflare API 사용)
- KV 바인딩 ALBUM → 네임스페이스 e949cb552fd740339d709f4cee3025d1 (stock-news-album)
- Cron Trigger "*/20 * * * *" 등록
- workers.dev 서브도메인 활성화

토큰은 환경변수에서만 읽고 절대 출력하지 않는다.
"""
import json
import os
import sys
import urllib.error
import urllib.request
import uuid

TOKEN = os.environ["CLOUDFLARE_API_TOKEN"]
ACCOUNT = os.environ.get("CLOUDFLARE_ACCOUNT_ID", "c535b3712d48ece07ab1b67d33b8ffe4")
API = "https://api.cloudflare.com/client/v4"
WORKER = "stock-news-album-api"
KV_NAMESPACE_ID = "e949cb552fd740339d709f4cee3025d1"
CRON = "*/20 * * * *"
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CODE_PATH = os.path.join(ROOT, "worker", "index.js")


def req(method, path, body=None, ctype=None):
    r = urllib.request.Request(API + path, data=body, method=method)
    r.add_header("Authorization", "Bearer " + TOKEN)
    if ctype:
        r.add_header("Content-Type", ctype)
    try:
        with urllib.request.urlopen(r, timeout=300) as resp:
            raw = resp.read().decode()
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        raise SystemExit("HTTP %s %s -> %s" % (e.code, path, e.read().decode()[:900]))


def main():
    code = open(CODE_PATH, "rb").read()
    meta = {
        "main_module": "index.js",
        "compatibility_date": "2026-11-01",
        "bindings": [
            {"type": "kv_namespace", "name": "ALBUM", "namespace_id": KV_NAMESPACE_ID}
        ],
    }
    boundary = "----" + uuid.uuid4().hex
    parts = []
    parts.append(
        (
            "--%s\r\nContent-Disposition: form-data; name=\"metadata\"\r\n"
            "Content-Type: application/json\r\n\r\n%s\r\n" % (boundary, json.dumps(meta))
        ).encode()
    )
    parts.append(
        (
            "--%s\r\nContent-Disposition: form-data; name=\"index.js\"; filename=\"index.js\"\r\n"
            "Content-Type: application/javascript+module\r\n\r\n" % boundary
        ).encode()
    )
    parts.append(code)
    parts.append(("\r\n--%s--\r\n" % boundary).encode())
    body = b"".join(parts)

    d = req("PUT", "/accounts/%s/workers/scripts/%s" % (ACCOUNT, WORKER), body,
            "multipart/form-data; boundary=" + boundary)
    res = d.get("result") or {}
    print("upload success:", d.get("success"), "errors:", d.get("errors"))
    print(json.dumps({k: res.get(k) for k in ("id", "etag", "modified_on", "created_on")}, ensure_ascii=False))

    sd = req("POST", "/accounts/%s/workers/scripts/%s/subdomain" % (ACCOUNT, WORKER),
             json.dumps({"enabled": True}).encode(), "application/json")
    print("workers.dev subdomain:", sd.get("success"))

    if "--no-cron" not in sys.argv:
        sc = req("PUT", "/accounts/%s/workers/scripts/%s/schedules" % (ACCOUNT, WORKER),
                 json.dumps([{"cron": CRON}]).encode(), "application/json")
        print("schedules:", sc.get("success"), json.dumps(sc.get("result"), ensure_ascii=False))

    b = req("GET", "/accounts/%s/workers/scripts/%s/bindings" % (ACCOUNT, WORKER))
    print("bindings:", json.dumps(b.get("result"), ensure_ascii=False))
    sc2 = req("GET", "/accounts/%s/workers/scripts/%s/schedules" % (ACCOUNT, WORKER))
    print("cron:", json.dumps(sc2.get("result"), ensure_ascii=False))


if __name__ == "__main__":
    main()
