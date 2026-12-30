"""The check that the submission kept the files that it must not change."""
from common import HERE, load_json, require, sha_file


def immutable_files(rt, seed):
    lock_path = HERE / "immutable.json"
    if not lock_path.is_file():
        raise RuntimeError("grading/immutable.json is missing: the evaluator lock was not generated")
    entries = load_json(lock_path)["participant_files"]
    require(entries, "empty immutable lock")
    changed = []
    for relative, expected in sorted(entries.items()):
        path = rt.submission / relative
        if path.is_symlink() or not path.is_file() or sha_file(path) != expected:
            changed.append(relative)
    require(not changed, "immutable files changed or missing: %s" % ", ".join(changed[:6]))
    return {"files": len(entries)}
