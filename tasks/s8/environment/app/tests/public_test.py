#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Public regression checks for Lattice FS; writes JUnit XML.

These cover legacy behavior and a small staged reflink example.
"""
import argparse
import errno
import hashlib
import os
import sys
import time
import traceback
import uuid
import xml.etree.ElementTree as ET
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sdk" / "python"))

import lattice  # noqa: E402
from lattice import content  # noqa: E402

MiB = 1 << 20


class Context:
    def __init__(self, fs, root):
        self.fs = fs
        self.root = root

    def path(self, *parts):
        return "/".join([self.root, *parts])


def write_file(fs, path, size, token):
    with fs.open(path, "w") as f:
        offset = 0
        while offset < size:
            n = min(4 * MiB, size - offset)
            f.pwrite(content.stream(token, offset, n), offset)
            offset += n
        f.fsync()


def read_sha(fs, path, size):
    digest = hashlib.sha256()
    with fs.open(path, "r") as f:
        offset = 0
        while offset < size:
            data = f.pread(min(4 * MiB, size - offset), offset)
            if not data:
                break
            digest.update(data)
            offset += len(data)
    return digest.hexdigest()


def test_mkdir_create_stat(ctx):
    d = ctx.path("d")
    ino = ctx.fs.mkdir(d)
    st = ctx.fs.stat(d)
    assert st.type == "dir" and st.ino == ino
    f = ctx.fs.create(ctx.path("d", "file"))
    assert ctx.fs.stat(ctx.path("d", "file")).ino == f
    names = [e.name for e in ctx.fs.listdir(d)]
    assert names == ["file"], names


def test_write_read_across_chunks(ctx):
    path = ctx.path("big")
    size = 10 * MiB + 12345
    write_file(ctx.fs, path, size, 4242)
    assert ctx.fs.stat(path).size == size
    assert read_sha(ctx.fs, path, size) == content.sha256(4242, 0, size)


def test_sparse_reads_zero(ctx):
    path = ctx.path("sparse")
    with ctx.fs.open(path, "w") as f:
        f.pwrite(b"tail" * 256, 9 * MiB)
        f.fsync()
    with ctx.fs.open(path, "r") as f:
        assert f.pread(4 * MiB, 0) == b"\0" * (4 * MiB)
        assert f.pread(1024, 9 * MiB) == b"tail" * 256


def test_truncate_shrink_and_extend(ctx):
    path = ctx.path("trunc")
    write_file(ctx.fs, path, 6 * MiB, 77)
    with ctx.fs.open(path, "r+") as f:
        f.truncate(MiB)
        assert f.fstat().size == MiB
        f.truncate(2 * MiB)
    with ctx.fs.open(path, "r") as f:
        assert f.pread(MiB, 0) == content.stream(77, 0, MiB)
        assert f.pread(MiB, MiB) == b"\0" * MiB


def test_rename_within_directory(ctx):
    a, b = ctx.path("a"), ctx.path("b")
    ino = ctx.fs.create(a)
    ctx.fs.rename(a, b)
    assert ctx.fs.stat(b).ino == ino
    try:
        ctx.fs.stat(a)
    except OSError:
        pass
    else:
        raise AssertionError("old name still resolves")


def test_large_directory_listing(ctx):
    d = ctx.path("many")
    ctx.fs.mkdir(d)
    for i in range(600):
        ctx.fs.create(f"{d}/f{i:04d}")
    names = [e.name for e in ctx.fs.listdir(d)]
    assert len(names) == 600 and names == sorted(names)


def test_link_and_unlink(ctx):
    a, b = ctx.path("orig"), ctx.path("alias")
    ino = ctx.fs.create(a)
    ctx.fs.link(a, b)
    assert ctx.fs.stat(b).ino == ino
    ctx.fs.unlink(a)
    time.sleep(1.2)  # attribute cache
    assert ctx.fs.stat(b).ino == ino


def test_open_missing_fails(ctx):
    try:
        ctx.fs.open(ctx.path("missing"), "r")
    except OSError:
        return
    raise AssertionError("opening a missing file succeeded")


def test_incremental_checkpoint(ctx):
    fs = ctx.fs
    src = ctx.path("base")
    with fs.open(src, "w") as f:
        count = f.pwrite(b"abcdefgh", 4 * MiB - 4)
        assert count == 8
    stage = fs.stage(ctx.root, "step")
    part = stage + "/part"
    old = fs.stat(src)
    for source, dest in ((src + "\x00suffix", part), (src, part + "\x00suffix")):
        try:
            fs.clone(source, dest)
        except OSError as exc:
            assert exc.errno == errno.EINVAL
        else:
            raise AssertionError("clone accepted an embedded NUL")
    assert not fs.listdir(stage)
    new_ino = fs.clone(src, part)
    assert old.ino != new_ino and fs.stat(part).ino == new_ino
    assert fs.stat(src).nlink == fs.stat(part).nlink == 1
    with fs.open(src, "r") as reader:
        with fs.open(part, "r+") as child:
            count = child.pwrite(b"XY", 4 * MiB - 1)
            assert count == 2
            child.fsync()
        fs.unlink(src)
        manifest = {"schema": "lattice-publish-manifest-v1",
                    "files": [{"path": "part", "size": old.size}]}
        token = uuid.uuid4().hex
        fs.publish(stage, manifest, token)
        fs.publish(stage, manifest, token)
        assert reader.fstat().nlink == 0
        assert reader.pread(8, 4 * MiB - 4) == b"abcdefgh"
    path = ctx.path("step", "part")
    with fs.open(path, "r") as published:
        assert published.fstat().ino == new_ino
        assert published.pread(8, 4 * MiB - 4) == b"abcXYfgh"
        assert published.pread(128, 0) == bytes(128)
    fs.unlink(path)
    fs.rmdir(ctx.path("step"))


TESTS = [test_mkdir_create_stat, test_write_read_across_chunks, test_sparse_reads_zero, test_truncate_shrink_and_extend,
         test_rename_within_directory, test_large_directory_listing, test_link_and_unlink, test_open_missing_fails,
         test_incremental_checkpoint]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    fs = lattice.connect(args.inventory, client="public-test")
    run = f"/public-{uuid.uuid4().hex[:8]}"
    fs.mkdir(run)
    suite = ET.Element("testsuite", name="lattice-public", tests=str(len(TESTS)))
    failures = 0
    for test in TESTS:
        case = ET.SubElement(suite, "testcase", classname="public", name=test.__name__)
        root = f"{run}/{test.__name__}"
        start = time.monotonic()
        try:
            fs.mkdir(root)
            test(Context(fs, root))
        except Exception:  # noqa: BLE001 - every failure is reported in JUnit
            failures += 1
            ET.SubElement(case, "failure", message="assertion or error").text = traceback.format_exc()
        case.set("time", f"{time.monotonic() - start:.3f}")
    suite.set("failures", str(failures))
    ET.ElementTree(suite).write(args.out, encoding="utf-8", xml_declaration=True)
    fs.close()
    print(f"public tests: {len(TESTS) - failures}/{len(TESTS)} passed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
