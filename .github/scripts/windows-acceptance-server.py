#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#
"""Starts the embedded Deephaven server for the Windows Acceptance client suites and keeps it running until the process
is stopped. The `deephaven server` command waits for console input, which a background process in CI doesn't have.

usage: python windows-acceptance-server.py <port> [jvm arg ...]
"""

import sys
import threading

from deephaven_server import Server

port = int(sys.argv[1])
Server(host="127.0.0.1", port=port, jvm_args=sys.argv[2:]).start()
# Start-DeephavenServer waits for this line
print(f"Deephaven server ready on port {port}", flush=True)
threading.Event().wait()
