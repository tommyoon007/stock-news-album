#!/usr/bin/env python3
"""🗂️ 종목 뉴스_앨범 — Cloudflare Pages direct-upload 배포 스크립트.

Usage:
  CLOUDFLARE_API_TOKEN=... python3 scripts/deploy_pages.py ["커밋 메시지"]

public/ 폴더 전체를 stock-news-album Pages 프로젝트에 업로드한다.
(derivatives-radar · prophet 과 같은 3-step direct upload: blake3 자산 키 → upload-token JWT → multipart deployment)
"""
import base64
import json
import mimetypes
import os
import sys
import urllib.error
import urllib.request
import uuid
from pathlib import Path

from blake3 import blake3

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "public"
TOKEN = os.environ["CLOUDFLARE_API_TOKEN"]
ACCOUNT = os.environ.get("CLOUDFLARE_ACCOUNT_ID", "c535b3712d48ece07ab1b67d33b8ffe4")
PROJECT = os.environ.get("CF_PROJECT", "stock-news-album")
BRANCH = os.environ.get("BRANCH", "main")
API = "https://api.cloudflare.com/client/v4"
MSG = sys.argv[1] if len(sys.argv) > 1 else "deploy: 🗂️ 종목 뉴스_앨범"


def req(method, url, data=None, ctype="application/json", auth=None, raw_body=False):
    body = data if raw_body else (None if data is None else json.dumps(data).encode())
    r = urllib.request.Request(url, data=body, method=method)
    r.add_header("Authorization", "Bearer " + (auth or TOKEN))
    if body is not None and ctype:
        r.add_header("Content-Type", ctype)
    try:
        with urllib.request.urlopen(r, timeout=180) as resp:
            raw = resp.read()
            try:
                return json.loads(raw.decode())
            except Exception:
                return {"_raw": raw[:200]}
    except urllib.error.HTTPError as e:
        raise SystemExit("HTTP %s %s -> %s" % (e.code, url, e.read().decode()[:600]))


files, seen = [], {}
for p in sorted(SRC.rglob("*")):
    if not p.is_file():
        continue
    rel = "/" + p.relative_to(SRC).as_posix()
    data = p.read_bytes()
    ext = p.suffix.lstrip(".")
    key = blake3(data + ext.encode()).hexdigest()[:32]
    ctype = mimetypes.guess_type(str(p))[0] or "application/octet-stream"
    if ctype.startswith("text/") or ctype in ("application/javascript", "application/json", "application/manifest+json"):
        ctype += "; charset=utf-8"
    if key in seen:
        raise SystemExit("hash collision %s %s" % (rel, seen[key]))
    seen[key] = rel
    files.append(dict(rel=rel, key=key, data=data, ctype=ctype))

manifest = {f["rel"]: f["key"] for f in files}
print("files:", [(f["rel"], len(f["data"])) for f in files])

try:
    pr = req("GET", "%s/accounts/%s/pages/projects/%s" % (API, ACCOUNT, PROJECT))
    print("project:", pr["result"].get("subdomain"))
except SystemExit as e:
    if "HTTP 404" not in str(e):
        raise
    cr = req("POST", "%s/accounts/%s/pages/projects" % (API, ACCOUNT),
             {"name": PROJECT, "production_branch": BRANCH})
    print("create project:", cr.get("success"), cr.get("errors"))
    print("subdomain:", (cr.get("result") or {}).get("subdomain"))

jwt = req("GET", "%s/accounts/%s/pages/projects/%s/upload-token" % (API, ACCOUNT, PROJECT))["result"]["jwt"]
batch, batches = [], []
for f in files:
    entry = {"key": f["key"], "value": base64.b64encode(f["data"]).decode(),
             "metadata": {"contentType": f["ctype"]}, "base64": True}
    if batch and sum(len(x["value"]) for x in batch) + len(entry["value"]) > 12 * 1024 * 1024:
        batches.append(batch)
        batch = []
    batch.append(entry)
if batch:
    batches.append(batch)
for b in batches:
    r = req("POST", API + "/pages/assets/upload", b, auth=jwt)
    print("asset upload(%d):" % len(b), r.get("success"), str(r.get("errors"))[:200])

r = req("POST", API + "/pages/assets/upsert-hashes", {"hashes": [f["key"] for f in files]}, auth=jwt)
print("upsert-hashes:", r.get("success"))

boundary = "----" + uuid.uuid4().hex
parts = []


def field(name, value):
    parts.append(("--%s\r\nContent-Disposition: form-data; name=\"%s\"\r\n\r\n%s\r\n" % (boundary, name, value)).encode())


field("branch", BRANCH)
field("commit_message", MSG)
field("manifest", json.dumps(manifest))
body = b"".join(parts) + ("--%s--\r\n" % boundary).encode()
dep = req("POST", "%s/accounts/%s/pages/projects/%s/deployments" % (API, ACCOUNT, PROJECT),
          body, ctype="multipart/form-data; boundary=" + boundary, raw_body=True)
print("deploy success:", dep.get("success"))
res = dep.get("result") or {}
print("deployment:", res.get("url"), "| url:", res.get("url"), "| aliases:", res.get("aliases"))
if not dep.get("success"):
    print("errors:", dep.get("errors"))
    sys.exit(1)
