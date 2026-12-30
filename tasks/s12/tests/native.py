"""Decode the independent SimAccel log channels without using the candidate."""
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import struct
import time

from fleet import DEVICES, again, write_json

HEADER = struct.Struct("<8sIIIIQ")
SEQ = struct.Struct("<QQQQQQIIIHH")
TOKEN = struct.Struct("<QQQQQIIIIQQ")
STEP = struct.Struct("<16Q4IQ")
ENTRY = struct.Struct("<QQIII")


def files(directory, pattern):
    return sorted(directory.glob(pattern))


def records(directory, pattern, magic, structure, version):
    for path in files(directory, pattern):
        with path.open("rb") as stream:
            header = stream.read(HEADER.size)
            if not header:
                continue
            signature, schema, size, number, incarnation, _ = HEADER.unpack(header)
            if (signature, schema, size) != (magic, version, structure.size):
                raise ValueError(f"{path}: unexpected {signature!r} v{schema} size {size}")
            if number != int(path.stem.split("-")[-1]):
                raise ValueError(f"{path}: wrong ordinal {number}")
            for record in structure.iter_unpack(stream.read()):
                yield incarnation, record


def tagged(directory):
    tags = {}
    incarnation = None
    for line in (directory / "tags.log").read_text().splitlines():
        if line.startswith("# incarnation "):
            incarnation = int(line.rsplit(" ", 1)[1])
        elif not line.startswith("#"):
            index, tag = line.split("\t", 1)
            tags[(incarnation, int(index))] = tag
    return tags


class Dense:
    def __init__(self):
        self.items = []
        self.index = {}

    def add(self, value):
        if value not in self.index:
            self.index[value] = len(self.items)
            self.items.append(value)
        return self.index[value]


def decode(directory, clock, faults, epochs, status, capture_end_ms):
    tag_names = tagged(directory)
    tags, releases = Dense(), Dense()
    sequences = {}
    close_causes = []  # (time, cause, epoch that begins)
    for fault in faults:
        if fault["kind"] in {"RESET", "NODE_DOWN"}:
            close_causes.append((fault["detail"].get("device_ms", fault["started_ms"]),
                                 "reset" if fault["kind"] == "RESET" else "wipe", str(fault["detail"].get("epoch"))))
    for inc, (stamp, seq, epoch, _seed, _model, lora, tag, _temp, _top, kind, flags) in records(
            directory, "seq-*.bin", b"SIMASEQ1", SEQ, 1):
        key = (inc, epoch, seq)
        at = clock.ns(stamp)
        if at > capture_end_ms and key not in sequences:
            continue  # Work after the capture has no complete records.
        if kind == 1:
            if key not in sequences:
                if flags:
                    raise ValueError(f"unmatched sequence rewrite {key}")
                sequences[key] = [str(seq), str(epoch), tags.add(tag_names[(inc, tag)]),
                                  releases.add(str(lora)), at, None, None]
        elif kind == 2:
            sequences[key][-2:] = [at, "close"]
        else:
            raise ValueError(f"unknown sequence kind {kind}")
    for earlier, later in zip(epochs, epochs[1:]):
        if earlier["epoch"] != later["epoch"]:
            start, end = earlier["at_ms"], later["at_ms"]
            if not any(start <= at <= end for at, _, _ in close_causes):
                close_causes.append((end, "reset", str(later["epoch"])))
    for row in sequences.values():
        for at, cause, epoch in sorted(close_causes):
            # A sequence of the epoch that begins can be open before the time of the cause is taken.
            if row[1] != epoch and row[4] <= at and (row[5] is None or row[5] > at):
                row[-2:] = [at, cause]
                break

    tokens = []
    for inc, (_step, stamp, seq, epoch, _charge, pos, token, tag, _, _model, lora) in records(
            directory, "tok-*.bin", b"SIMATOK1", TOKEN, 2):
        at = clock.ns(stamp)
        if 0 <= at <= capture_end_ms:
            tokens.append([at, str(seq), str(epoch), pos, token, tags.add(tag_names[(inc, tag)]),
                           releases.add(str(lora))])
    from evidence import WORKLOAD
    windows = WORKLOAD.WINDOWS
    input_tokens = defaultdict(int)
    window_inputs = defaultdict(int)
    steps_raw = list(records(directory, "step-*.bin", b"SIMASTP1", STEP, 1))
    entries = defaultdict(list)
    for inc, (step, seq, _pos, n_in, _flags) in records(directory, "ent-*.bin", b"SIMAENT1", ENTRY, 2):
        entries[(inc, step)].append((seq, n_in))
    steps = []
    for inc, row in steps_raw:
        step, epoch, accept, _, release, model_ns, charged_ns = row[:7]
        if clock.ns(accept) > capture_end_ms:
            continue
        count, _, _, flags = row[16:20]
        seqs = entries.pop((inc, step), [])
        if len(seqs) != count:
            raise ValueError(f"step {step} has {len(seqs)} entries, expected {count}")
        release_ids = {releases.items[sequences[(inc, epoch, seq)][3]] for seq, _ in seqs}
        if clock.ns(accept) >= 0:
            for seq, n_in in seqs:
                source = sequences[(inc, epoch, seq)]
                pair = source[2], source[3]
                input_tokens[pair] += n_in
                if windows["resident_at"] <= clock.ns(accept) < windows["release_at"]:
                    window_inputs[pair] += n_in
            steps.append([clock.ns(accept), clock.ns(release), epoch, count, len(release_ids - {"0"}),
                          model_ns, charged_ns, flags])
    loads = []
    for path in files(directory, "loads*.log"):
        for line in path.read_text().splitlines():
            if line.startswith("#") or not line:
                continue
            stamp, event, kind, release, handle, epoch, detail = line.split("\t", 6)
            when = clock.ns(int(stamp))
            if when <= capture_end_ms:
                loads.append({"t_ms": when, "event": event, "kind": "device" if event == "wipe" else kind,
                              "release": release, "handle": int(handle), "epoch": epoch,
                              "detail": dict(item.split("=", 1) for item in detail.split() if "=" in item)})
    return {"tags": tags.items, "releases": releases.items, "tokens": tokens,
            "sequences": [row for row in sequences.values() if 0 <= row[4] <= capture_end_ms],
            "inputs": [[tag, release, total, window_inputs[tag, release]]
                       for (tag, release), total in sorted(input_tokens.items())],
            "steps": steps, "loads": sorted(loads, key=lambda row: row["t_ms"]), "epochs": epochs,
            "log_dropped": int(status["records_dropped_total"])}


def sample(fleet, node, clock):
    data = fleet.rpc(node, "GetAdminStats")
    stamp = time.monotonic_ns()
    return {"at_ms": clock.ns(stamp), "epoch": data["device"]["epoch"],
            "resets_total": int(data["device"]["resets_total"]),
            "bad_weights_total": int(data["bad_weights_total"])}


def capture(fleet, clock, faults, epochs, capture_end_ms):
    """(records per device, {device: error}). A device without a readable log has no records."""
    devices, errors = {}, {}

    def collect(node):
        rotation = fleet.rpc(node, "RotateLogs")
        status = fleet.rpc(node, "GetLogStatus")
        write_json(fleet.root / node / "native-log-status.json", {"rotation": rotation, "status": status})
        return decode(fleet.devices[node].events, clock, [row for row in faults if row["target"] == node],
                      epochs[node], status, capture_end_ms)

    for node in DEVICES:
        try:
            devices[node] = again(collect, node)
        except Exception as error:
            errors[node] = f"device log unreadable: {type(error).__name__}: {error}"
            devices[node] = {name: [] for name in ("tags", "releases", "tokens", "sequences", "inputs", "steps", "loads")}
            devices[node].update(epochs=epochs[node], log_dropped=0)
    return devices, errors


def active_counts(fleet, at_ns):
    """Sequences of the trial's requests that are open at `at_ns`, by device."""
    def count(node):
        fleet.rpc(node, "RotateLogs")
        stats = fleet.rpc(node, "GetAdminStats")["device"]
        current = int(stats["epoch"])
        tags = tagged(fleet.devices[node].events)
        opened = set()
        for inc, (stamp, seq, epoch, _, _, _, tag, _, _, kind, _) in records(
                fleet.devices[node].events, "seq-*.bin", b"SIMASEQ1", SEQ, 1):
            if epoch != current or stamp > at_ns:
                continue
            if kind == 1 and tags[(inc, tag)].startswith("s12."):
                opened.add(seq)
            elif kind == 2:
                opened.discard(seq)
        return len(opened)

    with ThreadPoolExecutor(max_workers=len(DEVICES)) as pool:
        return dict(zip(DEVICES, pool.map(count, DEVICES)))
