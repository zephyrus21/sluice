# Fake Meta Graph API for local runs: accepts every request unless an event_id starts with "bad",
# so you can watch Sluice bisect a batch and dead-letter the bad event.
from http.server import BaseHTTPRequestHandler, HTTPServer


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"])).decode()
        bad = '"event_id": "bad' in body or '"event_id":"bad' in body
        print("REJECT" if bad else "OK", self.path, body[:300], flush=True)
        self.send_response(400 if bad else 200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        if bad:
            self.wfile.write(b'{"error":{"code":100,"message":"invalid parameter"}}')
        else:
            self.wfile.write(b'{"events_received":1}')

    def log_message(self, *args):
        pass


HTTPServer(("0.0.0.0", 8999), Handler).serve_forever()
