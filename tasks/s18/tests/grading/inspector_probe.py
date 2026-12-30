"""INS-001..003 and XOR-004: the participant's osprey-inspect against the evaluator's parser.

The inspector is untrusted submission code. It is never imported. The driver supplies
`ctx.inspect(arguments, label)`, which runs one command on a mounted fixture in its own container and returns
the exit status, the JSON object on stdout or None, and stderr. Every expected value comes from ckptfmt.py and
exists before the inspector runs, and the inputs are hashed again afterwards.
"""
from __future__ import annotations

import hashlib
from pathlib import Path
import shutil

import ckptfmt as C
import fixtures as F
from outcomes import VerifierBug, require


def tree_hashes(directory: Path) -> dict:
    result = {}
    for path in sorted(Path(directory).rglob("*")):
        if path.is_file():
            result[path.relative_to(directory).as_posix()] = hashlib.sha256(path.read_bytes()).hexdigest()
    return result


def sandbox_copy(source: Path, destination: Path) -> Path:
    if destination.exists():
        shutil.rmtree(destination)
    shutil.copytree(source, destination)
    for path in destination.rglob("*"):
        if path.is_file():
            path.chmod(0o444)
    return destination


def first_difference(expected, observed, path="$"):
    if type(expected) is not type(observed) and not (isinstance(expected, int) and isinstance(observed, int)
                                                     and type(observed) is not bool):
        return f"{path}: expected {type(expected).__name__}, got {type(observed).__name__}"
    if isinstance(expected, dict):
        if set(expected) != set(observed):
            return f"{path}: keys differ (missing {sorted(set(expected) - set(observed))[:5]}, " \
                   f"extra {sorted(set(observed) - set(expected))[:5]})"
        for key in expected:
            problem = first_difference(expected[key], observed[key], f"{path}.{key}")
            if problem:
                return problem
        return None
    if isinstance(expected, list):
        if len(expected) != len(observed):
            return f"{path}: length {len(observed)} != {len(expected)}"
        for index, (a, b) in enumerate(zip(expected, observed)):
            problem = first_difference(a, b, f"{path}[{index}]")
            if problem:
                return problem
        return None
    return None if expected == observed else f"{path}: expected {expected!r}, got {observed!r}"


def _inputs_unchanged(copy: Path, before: dict):
    require(tree_hashes(copy) == before, "osprey-inspect modified its input checkpoint")


def _show_fixtures(ctx, seed: int):
    root = ctx.scratch("fixtures-show", str(seed))
    for world in (3, 4, 6):
        F.make_v2(root / f"w{world}", seed, world, 16)
    F.make_v1(root / "v1-f32", seed, 16, compact=False)
    F.make_v1(root / "v1-bf16", seed, 16, compact=True)
    result = []
    for name in ("w3", "w4", "w6", "v1-f32", "v1-bf16"):
        (directory,) = [p for p in (root / name).iterdir() if p.is_dir()]
        result.append((name, directory))
    return result


def check_show(ctx, seed: int) -> dict:
    compared = []
    for name, directory in _show_fixtures(ctx, seed):
        try:
            expected = C.show_v1(directory) if name.startswith("v1") else C.show_v2(C.DirSource(directory),
                                                                                   directory.name)
        except C.Invalid as error:
            raise VerifierBug(f"fixture {name} rejected by the evaluator parser: {error}") from error
        copy = sandbox_copy(directory, ctx.scratch("inspect-input", f"show-{seed}-{name}") / directory.name)
        before = tree_hashes(copy)
        code, value, stderr = ctx.inspect(["show", str(copy)], f"show-{seed}-{name}")
        _inputs_unchanged(copy, before)
        require(code == 0 and value is not None, f"show {name}: exit {code}, stdout not one JSON object ({stderr})")
        problem = first_difference(expected, value)
        require(problem is None, f"show {name}: {problem}")
        compared.append(name)
    return {"fixtures": compared}


def check_verify(ctx, seed: int) -> dict:
    world = (3, 4, 6)[seed % 3]
    root = ctx.scratch("fixtures-verify", str(seed))
    shutil.rmtree(root, ignore_errors=True)
    variants = [("valid", None, F.base_variant(root, seed, world, 12))]
    variants += list(F.corruption_variants(root, seed, world, 12))
    results = {}
    for name, code, directory in variants:
        oracle = C.expected_verify(directory)
        intended = {"valid": True, "format": "osprey-ckpt-v2"} if code is None else {"valid": False, "error": code}
        if oracle != intended:
            raise VerifierBug(f"fixture {name}: evaluator parser says {oracle}, generator intended {intended}")
        copy = sandbox_copy(directory, ctx.scratch("inspect-input", f"verify-{seed}-{name}") / directory.name)
        before = tree_hashes(copy)
        exit_code, value, stderr = ctx.inspect(["verify", str(copy)], f"verify-{seed}-{name}")
        _inputs_unchanged(copy, before)
        if code is None:
            require(exit_code == 0 and value == intended,
                    f"verify valid fixture: exit {exit_code}, output {value} ({stderr})")
        else:
            require(exit_code == 3 and value is not None and value.get("valid") is False
                    and value.get("error") == code and isinstance(value.get("detail"), str)
                    and set(value) == {"valid", "error", "detail"},
                    f"verify {name}: expected exit 3 error {code}, got exit {exit_code} output {value}")
        results[name] = code or "valid"
    return {"world_size": world, "variants": results}


def check_plan(ctx, seed: int) -> dict:
    source_world = (4, 6, 3)[seed % 3]
    root = ctx.scratch("fixtures-plan", str(seed))
    shutil.rmtree(root, ignore_errors=True)
    directory = F.make_v2(root, seed, source_world, 12, tag="plan")
    copy = sandbox_copy(directory, ctx.scratch("inspect-input", f"plan-{seed}") / directory.name)
    before = tree_hashes(copy)
    checked = []
    for target in (1, 2, 3, 4, 6, 12):
        if target == source_world:
            continue
        expected = C.plan_v2(C.DirSource(directory), target, directory.name)
        code, value, stderr = ctx.inspect(["plan", str(copy), "--world-size", str(target)], f"plan-{seed}-{target}")
        require(code == 0 and value is not None, f"plan W={target}: exit {code} ({stderr})")
        problem = first_difference(expected, value)
        require(problem is None, f"plan W={target}: {problem}")
        checked.append(target)
    code, _value, _stderr = ctx.inspect(["plan", str(copy), "--world-size", "5"], f"plan-{seed}-bad")
    require(code == 2, f"plan with world size 5 must exit 2, got {code}")
    _inputs_unchanged(copy, before)
    return {"source_world_size": source_world, "targets": checked}


def check_stripes(ctx, seed: int) -> dict:
    """XOR-004. Derive the logical digests and ranges from the pristine v2 source."""
    import stripes
    root = ctx.scratch("fixtures-stripe", str(seed))
    world, target = ((3, 6), (4, 3), (6, 4))[seed % 3]
    directory = F.make_v2(root / "clean", seed, world, 12, tag="xor-v1")
    source = C.DirSource(directory)
    pristine_show = C.show_v2(source, directory.name)
    pristine_plan = C.plan_v2(source, target, directory.name)
    manifest = stripes.upgrade(directory)
    results = {}

    def probe(name, original, verb="verify", expected=None, error=None):
        expected = expected or {"valid": True, "format": stripes.FORMAT}
        try:
            stripes.validate(C.DirSource(original), original.name)
        except C.Invalid as invalid:
            if error != invalid.code:
                raise VerifierBug(f"stripe {name} expected {error}, observed {invalid}") from invalid
        else:
            if error:
                raise VerifierBug(f"stripe {name} unexpectedly valid")
        label = f"stripe-{seed}-{name}"
        copy = sandbox_copy(original, ctx.scratch("inspect-input", label) / original.name)
        before = tree_hashes(copy)
        args = [verb, str(copy)]
        if verb == "plan":
            args.extend(("--world-size", str(target)))
        code, value, stderr = ctx.inspect(args, label)
        _inputs_unchanged(copy, before)
        if error:
            require(code == 3 and isinstance(value, dict) and set(value) == {"valid", "error", "detail"}
                    and value["valid"] is False and value["error"] == error and isinstance(value["detail"], str),
                    f"stripe {name} expected {error}, got {code}, {value}")
        else:
            require(code == 0, f"stripe {name} failed with exit {code}: {stderr}")
            mismatch = first_difference(expected, value)
            require(mismatch is None, f"stripe {name} {mismatch}")
        results[name] = error or "valid"

    def clone(name):
        return shutil.copytree(directory, root / name / directory.name)

    probe("clean", directory)
    disjoint = clone("disjoint")
    faults = stripes.flip(disjoint, manifest, seed)
    repairs = faults["repairs"]
    probe("restorable", disjoint)
    probe("show", disjoint, "show", {**pristine_show, "format": stripes.FORMAT, "shards": manifest["shards"],
                                      "parity": manifest["parity"], "repairs": repairs})
    probe("plan", disjoint, "plan", {**pristine_plan, "repairs": repairs})
    collision = clone("collision")
    stripes.flip(collision, manifest, seed, collision=True)
    probe("collision", collision, error="block_checksum_mismatch")

    def toggle(path, offset):
        with path.open("r+b") as stream:
            stream.seek(offset)
            original = stream.read(1)[0]
            stream.seek(offset)
            stream.write(bytes([original ^ 1]))

    prefix = clone("prefix")
    toggle(prefix / manifest["shards"][1]["file"], 128)
    probe("prefix", prefix, error="shard_checksum_mismatch")
    parity = clone("parity")
    toggle(parity / manifest["parity"]["file"], 17)
    probe("parity", parity, error="shard_checksum_mismatch")
    # A self-consistent parity-file hash cannot excuse an invalid XOR equation.
    altered = C.read_manifest(C.DirSource(parity))
    altered["parity"]["sha256"] = C.DirSource(parity).sha256(altered["parity"]["file"])
    C.rewrite_manifest(parity, altered)
    probe("equation", parity, error="block_checksum_mismatch")
    whole = clone("whole")
    altered = C.read_manifest(C.DirSource(whole))
    altered["shards"][-1]["sha256"] = "0" * 64
    C.rewrite_manifest(whole, altered)
    probe("whole", whole, error="shard_checksum_mismatch")
    return {"source_world": world, "target_world": target, "repairs": repairs, "variants": results}


PROBES = {
    "INS-001": ("show", check_show),
    "INS-002": ("verify", check_verify),
    "INS-003": ("plan", check_plan),
    "XOR-004": ("stripe", check_stripes),
}
