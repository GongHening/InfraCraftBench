"""Standalone BlobStore process bound to an isolated trial network."""
from pathlib import Path
import signal
from cbtools.runtime.blobstore import BlobStore

store = BlobStore("/blobs", ("0.0.0.0", 8780), Path("/blob-token").read_text(), "/capture/blobstore.jsonl")
signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM, signal.SIGINT})
store.start()
try:
    signal.sigwait({signal.SIGTERM, signal.SIGINT})
finally:
    store.stop()
