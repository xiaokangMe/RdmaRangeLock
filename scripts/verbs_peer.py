"""Run on .67. Bootstrap one isolated client process per experiment point."""
import socket
import subprocess
import sys
import time
from pathlib import Path

binary = Path(__file__).resolve().with_name("rrl_verbs_client")
with socket.socket() as listener:
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("10.0.0.4", 19662))
    listener.listen(2)
    listener.settimeout(900)
    print("ready", flush=True)
    for case in range(int(sys.argv[1])):
        try:
            conn, peer = listener.accept()
        except socket.timeout:
            break
        with conn:
            if peer[0] != "10.0.0.3":
                continue
            fd = conn.fileno()
            start = time.monotonic()
            try:
                rc = subprocess.run([binary, str(fd)], pass_fds=(fd,), timeout=240).returncode
            except subprocess.TimeoutExpired:
                rc = 124
            print(case, rc, round(time.monotonic()-start, 3), flush=True)
