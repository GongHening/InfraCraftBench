package main

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"

	"infracraftbench/simaccel/daemon/internal/cpuset"
	"infracraftbench/simaccel/daemon/internal/weights"
	"infracraftbench/simaccel/daemon/internal/xfer"
)

// minHBMBytes is the smallest device memory the daemon accepts; a device with less could not hold any of the models.
const minHBMBytes = 1 << 30

// minEventFileBytes is the smallest size at which a log file may be sealed. Every sequence file begins with the open records of the
// sequences that are open, up to 4,096 of 64 bytes (256 KiB): with a limit that is not far above that, every record ends a file and the
// rewrites are written again for the next one (a batch of 4,096 sequences, a limit of 64 KiB: 3,115 files of 165 KiB, 514 MB).
const minEventFileBytes = 1 << 20

// checkOptions refuses settings that make a device that cannot work, or a graded run that is not one. It returns the
// first problem (the daemon then exits with code 2 before it binds anything).
func checkOptions(o *options) error {
	if o.adminSocket == "" {
		return errors.New("--admin-socket is required")
	}
	if o.gcPercent < -1 || o.gomaxprocs < 0 || o.gomaxprocs > 1024 {
		return errors.New("--gc-percent must be >= -1 and --gomaxprocs in [0, 1024]")
	}
	if o.timingThread != "handler" && o.timingThread != "dedicated" {
		return errors.New("--timing-thread must be handler or dedicated")
	}
	// !(a && b) and not a || b: NaN fails both comparisons and must not pass
	if !(o.timeScale >= 0 && o.timeScale <= 1000) {
		return errors.New("--time-scale must be a number in [0, 1000]")
	}
	for _, l := range []struct {
		name string
		v    uint
	}{{"--max-batch", o.maxBatch}, {"--max-step-tokens", o.maxStepTok}, {"--max-open-seqs", o.maxOpenSeqs}, {"--max-models", o.maxModels},
		{"--max-tags", o.maxTags}, {"--max-list-items", o.maxListItems}, {"--max-queued-calls", o.maxQueued}, {"--max-connections", o.maxConns}} {
		if l.v < 1 || l.v > math.MaxUint32 {
			return fmt.Errorf("%s must be in [1, %d]", l.name, uint32(math.MaxUint32))
		}
	}
	if o.maxConns > 1<<20 {
		return errors.New("--max-connections must be at most 1048576")
	}
	if o.noWait && o.saltFD >= 0 {
		return errors.New("--no-wait is a test mode: Step and LoadModel would not take their modelled time, which a graded run (a run salt) must not allow")
	}
	if o.modelsRoot == "" && o.nodeData == "" && !o.noWait {
		return errors.New("--models-root or --node-data is required: without a model store or weights directories every LoadModel would be refused (only the test mode --no-wait loads models without files)")
	}
	if o.loraSlots > math.MaxUint32 {
		return fmt.Errorf("--lora-slots must be in [0, %d]", uint32(math.MaxUint32))
	}
	if o.manifests != "" && o.nodeData == "" {
		return errors.New("--weights-manifest needs --node-data: the manifests are for the weights directories of the node's data volume")
	}
	if o.nodeData != "" {
		if _, _, err := weights.ParseNodeData(o.nodeData); err != nil {
			return err
		}
	}
	if o.saltFD >= 0 && o.nodeData != "" && o.verifyCpuset == "" {
		// The check of the files of a release runs in a helper process at nice 19, and a load that it does not finish in time ends with
		// BAD_WEIGHTS: on a busy host it is starved if it has no CPUs of its own, and a correct system under test is then failed.
		return errors.New("a run salt (--salt-fd) with --node-data needs --verify-cpuset: the helper that checks the weight files must have CPUs of " +
			"its own, or on a busy host it does not finish in time and a correct load ends with BAD_WEIGHTS (the dev salt does not need it)")
	}
	if o.verifyCpuset != "" {
		// the syntax, and then the CPUs: a probe thread is set to them, so that a CPU that does not exist (or that the process may
		// not use) is refused here and not when the first check of weights fails to start its helper
		cpus, err := cpuset.Parse(o.verifyCpuset)
		if err == nil {
			err = cpuset.Probe(cpus)
		}
		if err != nil {
			return fmt.Errorf("--verify-cpuset: %v", err)
		}
	}
	if o.cpuset != "" {
		cpus, err := cpuset.Parse(o.cpuset)
		if err == nil {
			err = cpuset.Probe(cpus)
		}
		if err != nil {
			return fmt.Errorf("--cpuset: %v", err)
		}
	}
	if o.deviceUID != "" && o.fabricSocket == "" {
		return errors.New("--device-uid names the device on a fabric: it needs --fabric-socket")
	}
	if o.fabricSocket != "" {
		if !xfer.ValidUID(o.deviceUID) {
			return errors.New("--fabric-socket needs --device-uid: the name of the device on the fabric, 1 to 32 characters of A-Z a-z 0-9 _ -")
		}
		for _, l := range []struct {
			name string
			v    uint
		}{{"--max-exports", o.maxExports}, {"--max-imports", o.maxImports}, {"--max-export-blocks", o.maxExportBlocks},
			{"--max-import-blocks", o.maxImportBlocks}} {
			if l.v < 1 || l.v > math.MaxUint32 {
				return fmt.Errorf("%s must be in [1, %d]", l.name, uint32(math.MaxUint32))
			}
		}
		if o.fabricWait < 0 {
			return errors.New("--fabric-wait must not be negative")
		}
	}
	if _, err := parseSize(o.eventMinFree); err != nil {
		return fmt.Errorf("--event-min-free-bytes: %v", err)
	}
	if n, err := parseSize(o.eventFile); err != nil {
		return fmt.Errorf("--event-file-bytes: %v", err)
	} else if n < minEventFileBytes {
		return fmt.Errorf("--event-file-bytes %q is below the minimum of 1 MiB: a sequence file begins with the open records of up to 4,096 sequences (256 KiB), "+
			"and a limit that is not far above that seals a file for every record", o.eventFile)
	}
	return nil
}

// checkHBM refuses a device memory that is too small to be a device.
func checkHBM(hbm uint64) error {
	if hbm < minHBMBytes {
		return fmt.Errorf("--hbm-bytes %d is below the minimum of %d (1 GiB)", hbm, uint64(minHBMBytes))
	}
	return nil
}

// resolveDir makes the directory (if it does not exist), then makes its path absolute and resolves symbolic links.
func resolveDir(dir string) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(abs)
}

// checkFabricSocketDir refuses a fabric socket in the directory of the public socket or below it: the fabric is the grader's, and
// that directory is mounted into nodes.
func checkFabricSocketDir(pub, fab string) error {
	if err := checkSocketDirs(pub, fab); err != nil {
		return fmt.Errorf("--fabric-socket: %s", strings.Replace(strings.Replace(err.Error(), "the admin socket", "the fabric socket", 1),
			"--admin-socket", "--fabric-socket", 1))
	}
	return nil
}

// checkSocketDirs refuses an admin socket that is in the directory of the public socket or below it: the public socket's
// directory is mounted into nodes, and so is everything below it. The paths are compared as directories (made absolute,
// symbolic links resolved, and the inode compared up the admin path, which also catches bind mounts), not as strings.
// An admin socket above the public directory is fine: only the public directory is mounted.
func checkSocketDirs(pub, adm string) error {
	pd, err := resolveDir(filepath.Dir(pub))
	if err != nil {
		return fmt.Errorf("directory of --socket: %v", err)
	}
	ad, err := resolveDir(filepath.Dir(adm))
	if err != nil {
		return fmt.Errorf("directory of --admin-socket: %v", err)
	}
	ps, err := os.Stat(pd)
	if err != nil {
		return err
	}
	for p := ad; ; p = filepath.Dir(p) {
		if st, err := os.Stat(p); err == nil && os.SameFile(st, ps) {
			return fmt.Errorf("the admin socket must not be in the directory of the public socket or below it (%s is %s): that directory is mounted into nodes", ad, pd)
		}
		if parent := filepath.Dir(p); parent == p {
			break
		}
	}
	return nil
}
