// simaccel-mkstore makes what the daemon loads weights from. It is for development and tests; the grader's store and the
// weights directories on its nodes come from the grader's own tooling and have the same layout.
//
// A model store (internal/weights): for each release a directory with a MANIFEST.json and sparse weight files of 1/scale of the
// real weight size, whose bytes are zero. An adapter (interface 0.2) is a release of the same kind in the same store.
//
//	simaccel-mkstore --root DIR --models sim-1b-v1,sim-7b-v1 [--adapters lora-alpha-v1:sim-7b-v1] [--scale 8]
//	simaccel-mkstore --root DIR --verify                       # re-hash every file against its manifest
//
// A weights directory of the node's data volume (docs/simaccel.md Section 3.8): the files of a release, small, with
// deterministic bytes, and the MANIFEST.json of the release in the canonical form. The manifest, which the daemon is given with
// --weights-manifest, is printed as one line.
//
//	simaccel-mkstore --weights-dir DIR --release lora-alpha-v1 --base sim-7b-v1 [--sizes weights-0000.bin:3000,weights-0001.bin:1500]
//	simaccel-mkstore --weights-dir DIR --release sim-3b-v1 [--sizes ...]            # a model: no --base
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"infracraftbench/simaccel/daemon/internal/dev"
	"infracraftbench/simaccel/daemon/internal/sac"
	"infracraftbench/simaccel/daemon/internal/weights"
)

func main() {
	root := flag.String("root", "", "store directory")
	models := flag.String("models", "", "model releases to create, e.g. sim-1b-v1,sim-7b-v1")
	adapters := flag.String("adapters", "", "adapter releases to create with the release of their base model, e.g. lora-alpha-v1:sim-7b-v1")
	scale := flag.Uint64("scale", 8, "the files are 1/scale of the real weight size")
	files := flag.Int("files", 1, "weight files per model or adapter")
	verify := flag.Bool("verify", false, "check the store instead of creating")
	wdir := flag.String("weights-dir", "", "make the weights directory of --release here (and print its manifest) instead of a store")
	release := flag.String("release", "", "with --weights-dir: the release, e.g. lora-alpha-v1 or sim-3b-v1")
	base := flag.String("base", "", "with --weights-dir: the release of the base model of an adapter (a model has none)")
	sizes := flag.String("sizes", "weights-0000.bin:3000,weights-0001.bin:1500", "with --weights-dir: NAME:BYTES,NAME:BYTES")
	flag.Parse()
	if *wdir != "" {
		os.Exit(makeWeightsDir(*wdir, *release, *base, *sizes))
	}
	if *root == "" {
		fmt.Fprintln(os.Stderr, "--root is required")
		os.Exit(2)
	}
	if *verify {
		os.Exit(verifyStore(*root))
	}
	for _, rel := range strings.Split(*models, ",") {
		rel = strings.TrimSpace(rel)
		if rel == "" {
			continue
		}
		id, ver, ok := weights.SplitRelease(rel)
		if !ok {
			fmt.Fprintf(os.Stderr, "bad release %q\n", rel)
			os.Exit(2)
		}
		spec, rc := sac.BuiltinModel(id, ver)
		if rc != sac.OK {
			fmt.Fprintf(os.Stderr, "%q is not in the device model table\n", rel)
			os.Exit(2)
		}
		if _, err := weights.Create(*root, id, ver, spec.WeightsBytes, *scale, *files); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		total := (spec.WeightsBytes + *scale - 1) / *scale
		fmt.Printf("%s: %d files, %d bytes (1/%d of %d)\n", rel, *files, total, *scale, spec.WeightsBytes)
	}
	for _, item := range strings.Split(*adapters, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		rel, baseRel, found := strings.Cut(item, ":")
		id, ver, ok := weights.SplitRelease(rel)
		bid, bver, bok := weights.SplitRelease(baseRel)
		if !found || !ok || !bok {
			fmt.Fprintf(os.Stderr, "bad adapter %q: RELEASE:BASE_RELEASE expected\n", item)
			os.Exit(2)
		}
		if _, rc := sac.BuiltinModel(bid, bver); rc != sac.OK {
			fmt.Fprintf(os.Stderr, "%q is not in the device model table\n", baseRel)
			os.Exit(2)
		}
		if _, err := weights.CreateAdapter(*root, id, ver, baseRel, dev.AdapterWeightsBytes, *scale, *files); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		total := (dev.AdapterWeightsBytes + *scale - 1) / *scale
		fmt.Printf("%s (adapter of %s): %d files, %d bytes (1/%d of %d)\n", rel, baseRel, *files, total, *scale, dev.AdapterWeightsBytes)
	}
}

// makeWeightsDir writes a weights directory and prints the line of its manifest.
func makeWeightsDir(dir, release, base, sizes string) int {
	if _, _, ok := weights.SplitRelease(release); !ok {
		fmt.Fprintf(os.Stderr, "--release %q is not <name>-<version>\n", release)
		return 2
	}
	kind := weights.KindModel
	if base != "" {
		if _, _, ok := weights.SplitRelease(base); !ok {
			fmt.Fprintf(os.Stderr, "--base %q is not <name>-<version>\n", base)
			return 2
		}
		kind = weights.KindAdapter
	}
	var list []weights.FileSize
	for _, item := range strings.Split(sizes, ",") {
		name, n, found := strings.Cut(strings.TrimSpace(item), ":")
		size, err := strconv.Atoi(n)
		if !found || err != nil || size < 0 || size > 64<<20 {
			fmt.Fprintf(os.Stderr, "bad --sizes item %q: NAME:BYTES expected, at most 64 MiB a file\n", item)
			return 2
		}
		list = append(list, weights.FileSize{Name: name, Bytes: size})
	}
	rel, err := weights.MakeDir(dir, kind, release, base, list)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	fmt.Println(string(rel.Raw))
	return 0
}

func verifyStore(root string) int {
	st, err := weights.Open(root)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	type item struct{ id, ver string }
	var items []item
	for _, e := range st.List(func(id, ver string) (uint64, bool) {
		s, rc := sac.BuiltinModel(id, ver)
		return s.WeightsBytes, rc == sac.OK
	}) {
		items = append(items, item{e.ModelID, e.Version})
	}
	for _, e := range st.ListAdapters(dev.AdapterWeightsBytes) {
		items = append(items, item{e.LoraID, e.Version})
	}
	bad := 0
	for _, e := range items {
		dir := filepath.Join(root, e.id+"-"+e.ver)
		raw, _ := os.ReadFile(filepath.Join(dir, weights.ManifestName))
		var m weights.Manifest
		_ = json.Unmarshal(raw, &m)
		for _, f := range m.Files {
			fh, err := os.Open(filepath.Join(dir, f.Name))
			if err != nil {
				fmt.Println("FAIL", e.id, e.ver, f.Name, err)
				bad++
				continue
			}
			h := sha256.New()
			_, err = io.Copy(h, fh)
			fh.Close()
			if err != nil || hex.EncodeToString(h.Sum(nil)) != f.SHA256 {
				fmt.Println("FAIL", e.id, e.ver, f.Name, "sha256 differs")
				bad++
				continue
			}
			fmt.Println("ok  ", e.id, e.ver, f.Name)
		}
	}
	if bad > 0 {
		return 1
	}
	return 0
}
