#!/usr/bin/env python3
"""Stands in for the runner: three HTTP listeners in the second container.

  127.0.0.1:8765  the "journal": in awman's hostPorts, a guest must reach it
  127.0.0.1:8766  on the pod's loopback but not in hostPorts: must stay unreachable
  0.0.0.0:8767    on the pod's address: must stay unreachable

Every request is printed, so the container's log shows what really arrived.
"""
import http.server
import threading
import time


def serve(bind, port, body):
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            print(f"HIT {bind}:{port} {self.path} from {self.client_address[0]}", flush=True)
            data = body.encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer((bind, port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()


serve("127.0.0.1", 8765, "JOURNAL-OK\n")
serve("127.0.0.1", 8766, "LEAK-loopback-8766\n")
serve("0.0.0.0", 8767, "LEAK-pod-address-8767\n")
print("listeners up", flush=True)
while True:
    time.sleep(3600)
