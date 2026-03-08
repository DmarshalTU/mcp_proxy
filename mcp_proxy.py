#!/usr/bin/env python3
"""
MCP SSE-to-stdio Proxy
======================
Bridges a remote MCP server (Server-Sent Events transport) to the local
stdio transport expected by MCP clients (e.g. Claude Desktop, Claude Code).

Usage:
    python mcp_proxy.py <SSE_URL> [options]

Examples:
    python mcp_proxy.py http://myserver:8080/sse
    python mcp_proxy.py http://myserver:8080/sse --log /tmp/proxy.log
    python mcp_proxy.py http://myserver:8080/sse --log -          # log to stderr
    python mcp_proxy.py http://myserver:8080/sse --timeout 20 --reconnect-delay 2
"""

# ---------------------------------------------------------------------------
# Imports
# ---------------------------------------------------------------------------
import argparse
import datetime
import os
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request

# ---------------------------------------------------------------------------
# Constants / Defaults
# ---------------------------------------------------------------------------
DEFAULT_ENDPOINT_TIMEOUT = 10   # seconds to wait for initial 'endpoint' SSE event
DEFAULT_RECONNECT_DELAY  = 1    # seconds between SSE reconnect attempts


# ---------------------------------------------------------------------------
# Argument Parsing
# ---------------------------------------------------------------------------
def parse_args() -> argparse.Namespace:
    """Parse and validate command-line arguments."""
    # Default log file is placed next to the script, named with the PID so
    # multiple concurrent instances never overwrite each other.
    default_log = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        f'mcp_proxy_{os.getpid()}.log',
    )

    parser = argparse.ArgumentParser(
        description='MCP SSE-to-stdio proxy — bridges a remote SSE MCP server to local stdio.',
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
        epilog='Log path "-" writes to stderr instead of a file.',
    )
    parser.add_argument(
        'sse_url', metavar='SSE_URL',
        help='Full URL of the remote MCP SSE endpoint (e.g. http://host:8080/sse)',
    )
    parser.add_argument(
        '--log', metavar='PATH', default=default_log,
        help='Path for the log file; use "-" to log to stderr',
    )
    parser.add_argument(
        '--timeout', metavar='SECONDS', type=float, default=DEFAULT_ENDPOINT_TIMEOUT,
        help='Seconds to wait for the initial endpoint event and per-reconnect waits',
    )
    parser.add_argument(
        '--reconnect-delay', metavar='SECONDS', type=float, default=DEFAULT_RECONNECT_DELAY,
        dest='reconnect_delay',
        help='Seconds to wait between SSE reconnect attempts',
    )
    return parser.parse_args()


# ---------------------------------------------------------------------------
# Logger
# ---------------------------------------------------------------------------
class Logger:
    """Thread-safe logger that writes timestamped lines to a file or stderr."""

    def __init__(self, path: str) -> None:
        if path == '-':
            self._file = sys.stderr
            self._owned = False
        else:
            log_dir = os.path.dirname(os.path.abspath(path))
            os.makedirs(log_dir, exist_ok=True)
            self._file = open(path, 'w', buffering=1, encoding='utf-8')
            self._owned = True
        self._lock = threading.Lock()

    def log(self, msg: str) -> None:
        ts = datetime.datetime.now().isoformat(timespec='milliseconds')
        with self._lock:
            self._file.write(f'{ts}  {msg}\n')

    def write_raw(self, text: str) -> None:
        """Write pre-formatted text (e.g. tracebacks) without a timestamp."""
        with self._lock:
            self._file.write(text)

    def close(self) -> None:
        if self._owned:
            self._file.close()


# ---------------------------------------------------------------------------
# SSE Reader Thread
# ---------------------------------------------------------------------------
def _build_post_url(sse_url: str, endpoint_data: str) -> str:
    """
    Resolve the POST endpoint URL from the SSE base URL and the payload of
    an 'endpoint' SSE event.

    The server typically sends a relative path such as '/messages?session=xyz'.
    This function strips the last path segment from *sse_url* (e.g. '/sse' ->
    '/') and resolves *endpoint_data* against that base, preserving the
    original scheme, host, and port.
    """
    parsed    = urllib.parse.urlparse(sse_url)
    base_path = parsed.path.rsplit('/', 1)[0] + '/'
    base_url  = parsed._replace(path=base_path, query='', fragment='').geturl()
    return urllib.parse.urljoin(base_url, endpoint_data.lstrip('/'))


def sse_reader_thread(
    sse_url:         str,
    endpoint_holder: list,           # endpoint_holder[0] holds the current POST URL
    endpoint_lock:   threading.Lock,
    endpoint_ready:  threading.Event,
    reconnect_delay: float,
    logger:          Logger,
) -> None:
    """
    Long-running daemon thread that maintains an SSE connection to *sse_url*.

    Responsibilities:
      - Parse the SSE event stream.
      - On 'endpoint' events: update *endpoint_holder* and signal *endpoint_ready*
        so the main thread can start (or resume) forwarding messages.
      - On JSON data events: write the MCP server's response to stdout so the
        local MCP client receives it.
      - On disconnect or error: clear *endpoint_ready*, sleep, and reconnect.
    """
    while True:
        logger.log(f'SSE connecting to {sse_url}')
        try:
            req = urllib.request.Request(
                sse_url, headers={'Accept': 'text/event-stream'}
            )
            with urllib.request.urlopen(req) as response:
                logger.log(f'SSE connected (HTTP {response.status})')
                ev_type = ''

                for raw_line in response:
                    line = raw_line.decode('utf-8', errors='replace').rstrip('\r\n')

                    if line.startswith('event:'):
                        ev_type = line[6:].strip()

                    elif line.startswith('data:'):
                        data = line[5:].strip()
                        logger.log(f'SSE ev={ev_type!r}  data={data[:200]!r}')

                        if ev_type == 'endpoint':
                            post_url = _build_post_url(sse_url, data)
                            with endpoint_lock:
                                endpoint_holder[0] = post_url
                            logger.log(f'Endpoint URL set to: {post_url}')
                            endpoint_ready.set()

                        elif data.startswith('{'):
                            # Forward the MCP JSON-RPC response to the local client.
                            payload = (data + '\n').encode('utf-8')
                            sys.stdout.buffer.write(payload)
                            sys.stdout.buffer.flush()
                            logger.log(f'-> stdout {len(payload)} bytes')

                    elif not line:
                        # Blank line marks the end of an SSE event block.
                        ev_type = ''

        except Exception as exc:
            logger.log(f'SSE error: {exc}')

        logger.log(f'SSE disconnected. Reconnecting in {reconnect_delay}s...')
        endpoint_ready.clear()
        time.sleep(reconnect_delay)


# ---------------------------------------------------------------------------
# Main stdin -> POST Loop
# ---------------------------------------------------------------------------
def stdin_to_post_loop(
    endpoint_holder: list,
    endpoint_lock:   threading.Lock,
    endpoint_ready:  threading.Event,
    timeout:         float,
    logger:          Logger,
) -> None:
    """
    Read JSON-RPC messages from stdin and POST them to the MCP server endpoint.

    Each message is retried once if the server returns HTTP 400
    'Invalid session ID', which can happen when the SSE connection drops and
    re-establishes a new session.  The retry waits for *endpoint_ready* to be
    re-signalled by the SSE reader thread before sending.
    """
    logger.log('Ready — reading stdin')

    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue

        logger.log(f'<- stdin {len(line)} bytes:  {line[:200]}')

        for attempt in range(2):
            # Wait for a valid endpoint URL (blocks if SSE is reconnecting).
            if not endpoint_ready.wait(timeout):
                logger.log('TIMEOUT: no endpoint available — dropping message')
                break

            with endpoint_lock:
                url = endpoint_holder[0]

            try:
                body = line.encode('utf-8')
                req  = urllib.request.Request(
                    url, data=body,
                    headers={'Content-Type': 'application/json'},
                )
                resp = urllib.request.urlopen(req)
                logger.log(f'POST {resp.status} OK')
                break  # message delivered successfully

            except urllib.error.HTTPError as exc:
                err_body = exc.read().decode('utf-8', errors='replace')
                logger.log(f'HTTP {exc.code} {exc.reason}: {err_body[:500]}')

                if exc.code == 400 and 'Invalid session ID' in err_body and attempt == 0:
                    # Session was invalidated by an SSE reconnect; wait for the
                    # new session and retry exactly once.
                    logger.log('Session expired — waiting for SSE to reconnect...')
                    endpoint_ready.clear()
                    if not endpoint_ready.wait(timeout):
                        logger.log('TIMEOUT: no new session — dropping message')
                        break
                    logger.log('New session acquired — retrying POST')
                    # Loop continues to attempt 1.
                else:
                    break  # Unrecoverable error or second attempt failed.

            except Exception as exc:
                logger.log(f'POST error: {exc}')
                logger.write_raw(traceback.format_exc())
                break

    logger.log('stdin EOF — proxy exiting')


# ---------------------------------------------------------------------------
# Entry Point
# ---------------------------------------------------------------------------
def main() -> None:
    args   = parse_args()
    logger = Logger(args.log)

    logger.log(
        f'mcp_proxy starting  '
        f'sse_url={args.sse_url}  '
        f'timeout={args.timeout}s  '
        f'reconnect_delay={args.reconnect_delay}s  '
        f'log={args.log}'
    )

    # Shared state between the SSE reader thread and the main thread.
    # A single-element list is used so the daemon thread can mutate the value
    # without needing a global variable.
    endpoint_holder: list = [None]   # [0] = current POST URL string, or None
    endpoint_lock   = threading.Lock()
    endpoint_ready  = threading.Event()

    # Start the SSE reader as a daemon thread so it exits automatically when
    # the main thread (stdin loop) finishes.
    reader = threading.Thread(
        target=sse_reader_thread,
        args=(
            args.sse_url,
            endpoint_holder,
            endpoint_lock,
            endpoint_ready,
            args.reconnect_delay,
            logger,
        ),
        daemon=True,
        name='sse-reader',
    )
    reader.start()

    # Block until the SSE server sends the POST endpoint URL.
    logger.log(f'Waiting up to {args.timeout}s for endpoint event...')
    if not endpoint_ready.wait(args.timeout):
        logger.log(
            'FATAL: timed out waiting for endpoint event. '
            'Check the SSE URL and that the server is running.'
        )
        sys.exit(1)

    stdin_to_post_loop(endpoint_holder, endpoint_lock, endpoint_ready, args.timeout, logger)
    logger.close()


if __name__ == '__main__':
    main()
