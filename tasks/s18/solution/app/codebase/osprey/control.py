# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Control-plane plumbing between ranks and the controller."""
import json
import logging
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

LOG = logging.getLogger("osprey.control")


def stop_requested(ctx):
    """The node agent puts the request beside the job file of the attempt."""
    return (ctx.attempt_dir / "stop").exists()


def report(ctx, kind, message, patience):
    """Tell the controller something about this attempt. Repeated for some seconds until there is an answer.

    An HTTP error is an answer too. It means that the attempt is over, and it ends this process.
    """
    body = json.dumps({"attempt_id": ctx.attempt_id, **message}).encode()
    request = Request(f"{ctx.api}/internal/jobs/{ctx.job_id}/{kind}", body, {"Content-Type": "application/json"})
    deadline = time.monotonic() + patience
    while True:
        try:
            with urlopen(request, timeout=5) as response:
                response.read()
            return
        except HTTPError:
            raise
        except OSError as error:
            if time.monotonic() > deadline:
                raise
            LOG.warning("the %s are sent again: %s", kind, error)
            time.sleep(0.2)


def report_step(ctx, step, loss):
    try:
        report(ctx, "metrics", dict(step=step, loss=loss), patience=5)
    except HTTPError:
        raise
    except OSError as error:
        LOG.warning("step %d is not reported, the report of the next one covers it: %s", step, error)


def report_commit(ctx, details, seconds):
    """Announce a durable commit. If this fails, the controller finds the checkpoint after the attempt."""
    report(ctx, "commits", dict(details, seconds=seconds), patience=60)
