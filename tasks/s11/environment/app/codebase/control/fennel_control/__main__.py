# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Entry point: python3 -m fennel_control (see settings.py for the environment)."""
import logging
import signal
import sys

from .server import build_server
from .settings import Settings


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s control %(levelname)s %(message)s")
    try:
        settings = Settings.from_env()
    except ValueError as exc:
        logging.error("configuration: %s", exc)
        return 2
    server = build_server(settings)

    def stop(signum, frame):
        logging.info("signal %s: shutting down", signum)
        server.shutdown_requested = True
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)
    logging.info("listening on %s:%s", *server.server_address[:2])
    try:
        server.serve_forever(poll_interval=0.25)
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        server.app.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
