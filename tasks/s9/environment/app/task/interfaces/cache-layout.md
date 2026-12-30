<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Node cache layout

Every node has an exclusive `cache_dir` (inventory). Engines that do not use the
loader (for example a SimAccel `weights_from_data` device) read published release
directories directly, so this layout is public.

```
<cache_dir>/
  releases/<root>/MANIFEST.json      canonical v2 manifest bytes of <root>
  releases/<root>/<file name>        every file listed by the manifest
  <anything else>                    daemon-private (staging, journals, trash)
```

* `releases/` holds only published directories named by their root (64 lowercase
  hex). Staging, temporary and trash directories live outside it, on the same
  file system, so that publication is one `rename(2)`.
* A published directory contains `MANIFEST.json` and exactly the listed files. All
  are regular files (no symbolic links, hard links to staging are permitted only
  if staging never writes them again) readable by the node's engine user.
* Before the rename the daemon has written, verified and `fsync`ed every file,
  written `MANIFEST.json` and `fsync`ed it, and `fsync`ed the staging directory.
  After the rename it `fsync`s `releases/`.
* Models sharing a root use a single directory with the first seal's manifest.
  Protection by any model applies to the whole publication. Activating another
  alias does not replace any file or the directory.
* Releases may share chunks, under the same or under other file names and offsets. A
  new release is assembled from verified local bytes where the node has them
  (REQ-S9-REU-001). The published files that the bytes come from stay as they are.
* When a download is abandoned (REQ-S9-EVC-003) all private files that belong to it
  are deleted, also those that an earlier process of the daemon left behind.
* Published files are never opened for writing again. Eviction renames the whole
  directory out of `releases/` (into private trash) and then deletes it.
  Engines that still map a deleted file keep valid pages (the inode lives on).
* The sum of regular-file sizes under `cache_dir` must stay within
  `capacity_bytes + 4194304` (see the specification). Metadata such as journals
  counts toward it.

The legacy layout `<cache_dir>/models/<model>/<version>/<file>` with partial files
in `<cache_dir>/tmp/` is not part of the new contract; legacy version queries are
answered through the daemon API.
