# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
import json
import logging
import os
from pathlib import Path
import threading

from .api import Server
from .job import Platform
from .supervisor import Supervisor


def main():
    logging.basicConfig(level="INFO", format="%(asctime)s %(name)s %(levelname)s %(message)s")
    inventory = json.loads(Path(os.environ.get("OSPREY_INVENTORY", "/etc/osprey/inventory.json")).read_bytes())
    platform = Platform(inventory["workers"], os.environ.get("OSPREY_CKPT_ROOT", "/shared/osprey/ckpt"))
    threading.Thread(target=Supervisor(platform).run, name="supervisor", daemon=True).start()
    Server(("", inventory["controller"]["api_port"]), platform).serve_forever()


if __name__ == "__main__":
    main()
