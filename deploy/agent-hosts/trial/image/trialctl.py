#!/usr/bin/env python3
"""A tiny client for awman's local API, for the trial only.

It talks HTTP over awman's owner-only Unix socket and uses nothing else of
awman, so it shows what the runner's container can do with the socket alone.

  trialctl status
  trialctl session WORKDIR          create a session, wait for its image, print the id
  trialctl run SESSION < script     start `exec prompt` with the script as the prompt, print the id
  trialctl cmd COMMAND              one line: status, exit code, error
  trialctl wait COMMAND [SECONDS]   wait until the command has ended, then like cmd
  trialctl out COMMAND              the command's output lines so far
  trialctl cancel COMMAND
  trialctl raw METHOD PATH [JSON]
"""
import http.client
import json
import os
import socket
import sys
import time

SOCKET = os.environ.get("AWMAN_SOCKET", "/run/awman/api.sock")
ENDED = {"done", "error", "failed", "cancelled", "canceled"}


class UnixConnection(http.client.HTTPConnection):
    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(SOCKET)


def call(method, path, body=None, timeout=30):
    conn = UnixConnection("localhost", timeout=timeout)
    headers = {"Content-Type": "application/json"} if body is not None else {}
    conn.request(method, path, json.dumps(body) if body is not None else None, headers)
    resp = conn.getresponse()
    text = resp.read().decode(errors="replace")
    conn.close()
    try:
        return resp.status, json.loads(text)
    except ValueError:
        return resp.status, text


def cmd_line(cid):
    _, c = call("GET", f"/v1/worker/commands/{cid}")
    if not isinstance(c, dict):
        return "?", str(c)
    err = c.get("error") or (c.get("result") or {}).get("error") or ""
    return c.get("status"), (
        f"{cid} status={c.get('status')} exit={c.get('exit_code')} attempt={c.get('attempt')} "
        f"started={c.get('started_at')} finished={c.get('finished_at')} error={json.dumps(err)}"
    )


def main():
    a = sys.argv[1:]
    if not a:
        sys.exit(__doc__)
    if a[0] == "status":
        st, s = call("GET", "/v1/status")
        if isinstance(s, dict):
            s.pop("capabilities", None)
        print(st, json.dumps(s))
    elif a[0] == "session":
        st, s = call("POST", "/v1/worker/sessions", {"session_type": "local", "workdir": a[1]})
        if st >= 300:
            sys.exit(f"session refused: {st} {s}")
        sid = s["id"]
        for _ in range(120):
            _, s = call("GET", f"/v1/worker/sessions/{sid}")
            if s.get("setup_status") == "ready":
                print(sid)
                return
            if s.get("setup_status") in ("failed", "error"):
                sys.exit(f"setup failed: {json.dumps(s.get('setup'))}")
            time.sleep(1)
        sys.exit("setup timed out")
    elif a[0] == "run":
        st, c = call("POST", "/v1/worker/commands",
                     {"session_id": a[1], "subcommand": "exec prompt", "args": [sys.stdin.read()]})
        if st >= 300:
            sys.exit(f"command refused: {st} {c}")
        print(c["id"])
    elif a[0] == "cmd":
        print(cmd_line(a[1])[1])
    elif a[0] == "wait":
        end = time.time() + float(a[2] if len(a) > 2 else 120)
        while time.time() < end:
            status, line = cmd_line(a[1])
            if status in ENDED:
                print(line)
                return
            time.sleep(1)
        print("STILL-RUNNING " + cmd_line(a[1])[1])
        sys.exit(3)
    elif a[0] == "out":
        # The events route is a stream that stays open while the command runs.
        conn = UnixConnection("localhost", timeout=3)
        conn.request("GET", f"/v1/worker/commands/{a[1]}/events")
        resp = conn.getresponse()
        buf = b""
        try:
            while True:
                chunk = resp.read1(65536)
                if not chunk:
                    break
                buf += chunk
        except (socket.timeout, TimeoutError):
            pass
        for line in buf.decode(errors="replace").splitlines():
            if line.startswith("data: "):
                try:
                    p = json.loads(line[6:]).get("payload", {})
                except ValueError:
                    continue
                if p.get("type") in ("stdout_line", "stderr_line"):
                    print(p.get("data"))
    elif a[0] == "cancel":
        print(*call("POST", f"/v1/worker/commands/{a[1]}/cancel"))
    elif a[0] == "raw":
        print(*call(a[1], a[2], json.loads(a[3]) if len(a) > 3 else None))
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    try:
        main()
    except (ConnectionRefusedError, FileNotFoundError) as e:
        sys.exit(f"awman does not answer on {SOCKET}: {e}")
