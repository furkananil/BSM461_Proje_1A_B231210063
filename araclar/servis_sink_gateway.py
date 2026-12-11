# -*- coding: utf-8 -*-
"""Internal test-only HTTP gateway for idempotent MongoDB and Elasticsearch sinks."""
import json
import re
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

from elasticsearch import Elasticsearch, helpers
from pymongo import MongoClient, ReplaceOne
from ortak import ES_ADRES, MONGO_ADRES

TARGET = re.compile(r"^(bsm461-test|satis)-[a-z0-9-]{1,80}$")   # satis-*: proje servis hedefleri (akis_satis.py)
mongo = MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=3000)
es = Elasticsearch(ES_ADRES, request_timeout=10, max_retries=2, retry_on_timeout=True)

class Handler(BaseHTTPRequestHandler):
    def send_json(self, status, value):
        body = json.dumps(value, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path != "/health":
            return self.send_json(404, {"error": "not found"})
        try:
            mongo.admin.command("ping")
            es.cluster.health()
            return self.send_json(200, {"ok": True, "mongo": True, "elasticsearch": True})
        except Exception as exc:
            return self.send_json(503, {"ok": False, "error": str(exc)})

    def do_POST(self):
        parts = [unquote(x) for x in self.path.strip("/").split("/")]
        if len(parts) != 2 or parts[0] not in ("mongo", "elasticsearch") or not TARGET.fullmatch(parts[1]):
            return self.send_json(400, {"error": "only bsm461-test-* or satis-* targets are allowed"})
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if size <= 0 or size > 5_000_000:
                return self.send_json(413, {"error": "payload must be 1..5000000 bytes"})
            docs = json.loads(self.rfile.read(size))
            if not isinstance(docs, list) or len(docs) > 5000:
                return self.send_json(400, {"error": "expected a list of at most 5000 documents"})
            for doc in docs:
                if not isinstance(doc, dict) or doc.get("test_run") != parts[1] or not doc.get("doc_id"):
                    return self.send_json(400, {"error": "document run/id validation failed"})
            if not docs:
                return self.send_json(200, {"accepted": 0})
            for attempt in range(3):
                try:
                    if parts[0] == "mongo":
                        coll = mongo["bsm461" if parts[1].startswith("satis-") else "bsm461_test"][parts[1]]
                        ops = [ReplaceOne({"_id": d["doc_id"]}, d, upsert=True) for d in docs]
                        result = coll.bulk_write(ops, ordered=False)
                        result_count = result.upserted_count + result.matched_count
                    else:
                        actions = [{"_index": parts[1], "_id": d["doc_id"], "_source": d} for d in docs]
                        result_count, errors = helpers.bulk(es, actions, raise_on_error=True, max_retries=2)
                        if errors:
                            raise RuntimeError(f"bulk errors: {errors[:3]}")
                        es.indices.refresh(index=parts[1])
                    print(f"SINK_WRITE service={parts[0]} target={parts[1]} rows={len(docs)} attempt={attempt + 1}", flush=True)
                    return self.send_json(200, {"accepted": len(docs), "upserted_or_matched": result_count})
                except Exception:
                    if attempt == 2:
                        raise
                    time.sleep(0.25 * (2 ** attempt))
        except Exception as exc:
            print(f"SINK_ERROR path={self.path} error={exc!r}", flush=True)
            return self.send_json(503, {"error": str(exc)})

    def log_message(self, fmt, *args):
        print("GATEWAY " + (fmt % args), flush=True)

if __name__ == "__main__":
    print("SINK_GATEWAY listening on 0.0.0.0:8765; bsm461-test-* and satis-* targets", flush=True)
    ThreadingHTTPServer(("0.0.0.0", 8765), Handler).serve_forever()