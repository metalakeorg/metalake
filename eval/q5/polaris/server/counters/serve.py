"""Serves the q5 nftables counters' byte values as one small JSON object."""
import json
import os
import subprocess
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NAMES = ("pg_in", "pg_out", "s3_in", "s3_out")


def read():
    out = subprocess.run(
        ["nft", "-j", "list", "counters", "table", "inet", "q5"],
        check=True, capture_output=True, text=True,
    ).stdout
    found = {}
    for item in json.loads(out).get("nftables", []):
        c = item.get("counter")
        if c and c.get("name") in NAMES:
            found[c["name"]] = c.get("bytes", 0)
            found[c["name"] + "_packets"] = c.get("packets", 0)
    return {n: found.get(n) for n in NAMES} | {n + "_packets": found.get(n + "_packets") for n in NAMES}


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        try:
            body, code = json.dumps(read()).encode(), 200
        except Exception as e:  # the client records the failure; the server keeps serving
            body, code = json.dumps({"error": str(e)}).encode(), 500
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("0.0.0.0", int(os.environ.get("Q5_COUNTERS_PORT", "9100"))), Handler).serve_forever()
