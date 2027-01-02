# Data and tools

[The catalog](catalog.toml) describes 15 published data or tool packages, one local tool package and one X2 Docker archive.
A package uses a Docker image for transport. The [resource loader](../src/infracraftbench/runner/resources.py)
creates a stopped container with networking disabled, copies `/infracraftbench-assets/` and removes the
container. If the payload contains `assets.tar.gz` it unpacks that file. The grader runs the workload
in separate containers selected by the [image catalog](../images/catalog.toml).

## Prepare a machine

```bash
./icb assets --list
./icb assets --task X2 --list
./icb grade --task X2 --pull-only
```

Ordinary grading reuses Docker's cache. To keep a prepared directory of unpacked assets, use the same
`CB_DOCKER` setting for preparation and grading. The directory should be on a filesystem large enough
for the selected datasets and their per-run copies.

```bash
export CB_ASSET_DIR=/srv/icb-assets
./icb assets --task X2 --out "$CB_ASSET_DIR"
./icb assets --name f2-vendor --out "$CB_ASSET_DIR"
```

Each directory is named by its catalog key, for example `/srv/icb-assets/f2-vendor/vendor`.
Existing directories are reused. Pick a new directory when intentionally refreshing a package.
The grading command uses a private copy of a prepared package and falls back to Docker for a missing one.
An explicit task override such as `CB_F2_VENDOR` still takes precedence.
The X2 archive is loaded only if the target `quarry-base/debian-runtime:frozen` is missing.
`--pull-only` downloads the transport image. Loading the saved image happens at grading time.

## Where each package comes from

| Catalog name | Task inputs and available source recipes |
| --- | --- |
| `f1-kit` | [F1-D2](../tasks/f1-d2/tests/build-kit) and [F1-D3](../tasks/f1-d3/tests/build-kit) each have a complete recipe for the same tool bundle |
| `idload` | [Local Go build](../infrastructure/loadgen/Dockerfile) for paired measurements. Run `./icb build loadgen` after source changes or set `CB_IDLOAD_DIR` to a directory containing the matching `idload`, `idcheck` and `idfs` executables. |
| `f1-d4-tools` | [F1-D4 storage tools](../tasks/f1-d4/tests/runtime/prepare) |
| `f1-d5-tools` | [F1-D5 storage tools](../tasks/f1-d5/tests/prepare-tools) |
| `f2-d2-kit`, `f2-d3-kit` | [F2-D2](../tasks/f2-d2/tests/build-kit) and [F2-D3](../tasks/f2-d3/tests/build-kit) |
| `f2-d4-kit` | [F2-D4](../tasks/f2-d4/) native source cache and Python environment |
| `f2-vendor` | Shared Go dependencies for the F2 tasks and [S11](../tasks/s11/) |
| `f3-corpus-v1` | [S19](../tasks/s19/) training data, with provenance in [datasets/corpus](../datasets/corpus/) |
| `f3-d3-assets` | [F3-D3](../tasks/f3-d3/) runtime, corpus, Go toolchain and module cache |
| `s2-assets`, `s3-assets` | [S2](../tasks/s2/) and [S3](../tasks/s3/) task-specific evaluation bundles |
| `s12-assets` | [S12 bootstrap](../tasks/s12/tests/bootstrap) and Python dependencies |
| `x2-simulator-tools`, `x2-debian` | [X2 preparation](../tasks/x2/tests/runtime/prepare), TypeScript package and saved Debian base image |
| `x3-assets` | [X3](../tasks/x3/tests/runtime/) dataset, Go and training tools |
| `x5-assets` | [X5](../tasks/x5/) training and simulator kits |

Some published packages contain additional external files. The recipe links identify source components.
Use `icb assets` for the complete distributed payload.

## Package prepared files

Use a dedicated directory containing only files intended for distribution. The layout under it must
match the paths in `catalog.toml`. The two examples below build local transport images.

```bash
assets/pack.sh /srv/icb-assets/f2-vendor local/bench:f2-vendor
assets/pack.sh --tar /srv/icb-assets/x2-simulator-tools local/bench:x2-tools
```

The S2 and X2 public Dockerfiles read `assets.tar.gz`, so use `--tar` for `s2-assets` and
`x2-simulator-tools`. F2 vendor, F3-D3 and S12 agent builds copy files directly and need the plain
directory layout. An X2 image archive must contain `debian-runtime-input.tar`. The packaging script
does not upload images or update the catalogs.
