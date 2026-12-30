package weights

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"

	"golang.org/x/sys/unix"
)

// The read-only view of the node's data volume (interface 0.2): a weights directory is an absolute path below the node's
// data directory (the data_dir of the node), which the daemon maps to a directory of the host (--node-data NODE_PATH=HOST_DIR).
// The device follows no symbolic link, accepts no "." or ".." component, no empty component and no trailing "/". The path
// is checked as a string first (Below: BAD_MODEL or BAD_LORA when it fails), and the directory is then opened from a descriptor
// of the host directory by one openat2 that refuses a symbolic link, a mount point and anything outside the volume, or, where
// the kernel has no openat2 (or a filter refuses it), component by component with openat(O_NOFOLLOW) and a look at the mount that
// each component is on (Open: MODEL_FILES when a component is missing, is a symbolic link or is on another mount). The files of the
// directory are opened relative to the descriptor of the directory, so what the check found is what is read, whatever happens to
// the names afterwards. They are not looked at for mounts: a listed file that is a mount point is read like any other, and what
// makes it the file of the release is its content, which has to be the listed one.

// ErrNotFound is returned by Open and the file operations of a Dir when something is missing, is not of the right type
// (a directory where a regular file is expected and the other way round) or is a symbolic link.
var ErrNotFound = errors.New("not found")

// DataView maps the data directory of a node to a directory of the host.
type DataView struct {
	nodePath string
	host     string
	root     int     // descriptor of the host directory
	rootOn   mountOf // the mount it is on: the component-wise open stays on it
	// onFallback is called, once in the life of the process, when openat2 has been found unusable and the directories are opened
	// component by component from now on (set by the caller after OpenDataView; the daemon logs it and puts it into the
	// configuration warnings).
	onFallback func(why error)
}

// mountOf says which mount a descriptor is on: the device number and, where the kernel gives one (statx, Linux 5.8), the mount id,
// which also tells a bind mount of the same file system from the volume itself.
type mountOf struct {
	dev    uint64
	mnt    uint64
	hasMnt bool
}

// same reports whether two descriptors are on the same mount: by the mount id where the kernel gives one (as RESOLVE_NO_XDEV does,
// a subvolume with a device number of its own is no other mount), else by the device number.
func (a mountOf) same(b mountOf) bool {
	if a.hasMnt && b.hasMnt {
		return a.mnt == b.mnt
	}
	return a.dev == b.dev
}

// statx is the system call (a variable, so that a test can make it fail as a filter would).
var statx = unix.Statx

func mountOfFd(fd int) (mountOf, error) {
	var stx unix.Statx_t
	err := statx(fd, "", unix.AT_EMPTY_PATH, unix.STATX_MNT_ID, &stx)
	if err == nil {
		return mountOf{dev: unix.Mkdev(stx.Dev_major, stx.Dev_minor), mnt: stx.Mnt_id, hasMnt: stx.Mask&unix.STATX_MNT_ID != 0}, nil
	}
	// no statx here, or a filter that does not know it: the device number, which tells another file system from the volume but not a
	// bind mount of the volume's own
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return mountOf{}, err
	}
	return mountOf{dev: uint64(st.Dev)}, nil
}

// ParseNodeData splits "NODE_PATH=HOST_DIR" (the value of --node-data).
func ParseNodeData(spec string) (nodePath, hostDir string, err error) {
	i := strings.IndexByte(spec, '=')
	if i <= 0 || i == len(spec)-1 {
		return "", "", fmt.Errorf("--node-data %q: NODE_PATH=HOST_DIR expected", spec)
	}
	nodePath, hostDir = spec[:i], spec[i+1:]
	if _, ok := splitAbs(nodePath); !ok || nodePath == "/" {
		return "", "", fmt.Errorf("--node-data: %q is not an absolute path without \".\", \"..\" or empty components, other than /", nodePath)
	}
	if !filepath.IsAbs(hostDir) {
		return "", "", fmt.Errorf("--node-data: the host directory %q is not an absolute path", hostDir)
	}
	return nodePath, hostDir, nil
}

// OpenDataView opens the host directory (symbolic links in its own path are resolved: the grader configured it).
func OpenDataView(nodePath, hostDir string) (*DataView, error) {
	real, err := filepath.EvalSymlinks(hostDir)
	if err != nil {
		return nil, err
	}
	fd, err := unix.Open(real, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("--node-data: %s: %w", hostDir, err)
	}
	on, err := mountOfFd(fd)
	if err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("--node-data: %s: %w", hostDir, err)
	}
	return &DataView{nodePath: nodePath, host: real, root: fd, rootOn: on}, nil
}

// OnFallback sets the function that is called when the directories of the view are, from now on, opened component by component
// because openat2 cannot be used (once in the life of the process, with the error that showed it).
func (v *DataView) OnFallback(f func(why error)) {
	if v != nil {
		v.onFallback = f
	}
}

// Close releases the descriptor of the host directory.
func (v *DataView) Close() {
	if v != nil && v.root >= 0 {
		_ = unix.Close(v.root)
		v.root = -1
	}
}

// NodePath is the data directory as the node sees it.
func (v *DataView) NodePath() string { return v.nodePath }

// splitAbs splits an absolute path into its components. ok is false for a path that is not absolute, has a NUL, an empty
// component (a double or a trailing "/"), a "." or ".." component, or is longer than 4096 bytes or deeper than 64 components.
func splitAbs(p string) ([]string, bool) {
	if len(p) < 1 || len(p) > 4096 || p[0] != '/' || strings.IndexByte(p, 0) >= 0 {
		return nil, false
	}
	if p == "/" {
		return nil, true
	}
	parts := strings.Split(p[1:], "/")
	if len(parts) > 64 {
		return nil, false
	}
	for _, c := range parts {
		if c == "" || c == "." || c == ".." || len(c) > 255 {
			return nil, false
		}
	}
	return parts, true
}

// Below reports whether path is a weights directory of the view as a string: absolute, clean, and strictly below the data
// directory of the node. It returns the components below the data directory.
func (v *DataView) Below(path string) ([]string, bool) {
	if v == nil {
		return nil, false
	}
	parts, ok := splitAbs(path)
	if !ok {
		return nil, false
	}
	node, _ := splitAbs(v.nodePath)
	if len(parts) <= len(node) {
		return nil, false
	}
	for i, c := range node {
		if parts[i] != c {
			return nil, false
		}
	}
	return parts[len(node):], true
}

// Dir is an open directory of the view. The descriptor is used by the file operations below and handed to the helper.
type Dir struct{ fd int }

// noOpenat2 is set once the kernel (before 5.6) or a seccomp filter has refused openat2: Open then opens the components one by
// one. Tests set it to run the same checks on that path.
var noOpenat2 atomic.Bool

// openat2 is the system call (a variable, so that a test can make it fail as a filter would).
var openat2 = unix.Openat2

// Open opens the directory with these components below the data directory, without following a symbolic link and without
// leaving the volume: a component that is missing, is not a directory, is a symbolic link, or is (or lies below) a mount point
// is ErrNotFound. For openat2 any mount point is one; for the component-wise open it is a file system other than the volume's
// and, where statx gives mount ids, a bind mount of the volume's own file system as well.
func (v *DataView) Open(parts []string) (*Dir, error) {
	for _, c := range parts {
		if c == "" || c == "." || c == ".." || strings.ContainsAny(c, "/\x00") {
			return nil, ErrNotFound
		}
	}
	if len(parts) > 0 && !noOpenat2.Load() {
		// One call for the whole path. O_NOFOLLOW on each component keeps out the symbolic links but not a file system that
		// someone mounted in the volume: RESOLVE_NO_XDEV keeps the device in the volume, and RESOLVE_BENEATH and
		// RESOLVE_NO_SYMLINKS make the kernel, not this code, the judge of what leads out of it.
		how := unix.OpenHow{
			Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC,
			Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV,
		}
		fd, err := openat2(v.root, strings.Join(parts, "/"), &how)
		switch err {
		case nil:
			return &Dir{fd: fd}, nil
		case unix.ENOENT, unix.ENOTDIR, unix.ELOOP, unix.EXDEV:
			return nil, ErrNotFound
		case unix.ENOSYS, unix.EINVAL, unix.EPERM:
			// No such call here (or a filter that denies what it does not know): one component at a time, for the life of the
			// process. That is a weaker check (the mount of each component is looked at, but it is not the kernel that judges the
			// path), and nobody should find it out by accident: the first time is reported.
			if noOpenat2.CompareAndSwap(false, true) && v.onFallback != nil {
				v.onFallback(err)
			}
		default:
			return nil, err
		}
	}
	return v.openByComponents(parts)
}

// openByComponents is Open for a kernel without openat2: openat(O_NOFOLLOW|O_DIRECTORY) for each component in turn, and a look at
// the mount that the component is on: one that is not the mount of the volume (a file system mounted in it) is not found, as
// RESOLVE_NO_XDEV would have it. (Where the kernel gives mount ids, a bind mount of the volume's own file system is not found
// either; elsewhere only a different file system is.)
func (v *DataView) openByComponents(parts []string) (*Dir, error) {
	// close-on-exec from the start: a descriptor made in two steps could be inherited by a process that another goroutine starts
	// between them
	cur, err := unix.FcntlInt(uintptr(v.root), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	for _, c := range parts {
		next, err := unix.Openat(cur, c, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		_ = unix.Close(cur)
		if err != nil {
			if err == unix.ENOENT || err == unix.ENOTDIR || err == unix.ELOOP {
				return nil, ErrNotFound
			}
			return nil, err
		}
		cur = next
		on, err := mountOfFd(cur)
		if err != nil {
			_ = unix.Close(cur)
			return nil, err
		}
		if !on.same(v.rootOn) {
			_ = unix.Close(cur)
			return nil, ErrNotFound
		}
	}
	return &Dir{fd: cur}, nil
}

// OpenDirPath opens an existing directory by its path, without following a symbolic link in the last component (the model
// store's directories; the path of the store itself has been resolved).
func OpenDirPath(path string) (*Dir, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, ErrNotFound
	}
	return &Dir{fd: fd}, nil
}

// Close releases the descriptor.
func (d *Dir) Close() {
	if d != nil && d.fd >= 0 {
		_ = unix.Close(d.fd)
		d.fd = -1
	}
}

// File returns a duplicate of the descriptor as an *os.File (for the helper process; the caller closes it).
func (d *Dir) File() (*os.File, error) {
	fd, err := unix.FcntlInt(uintptr(d.fd), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), "weights-dir"), nil
}

// Regular reports the size of a regular file of the directory; ErrNotFound if there is none, or it is another kind of file
// (a symbolic link is none).
func (d *Dir) Regular(name string) (int64, error) {
	if !goodFileName(name) {
		return 0, ErrNotFound
	}
	var st unix.Stat_t
	if err := unix.Fstatat(d.fd, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if err == unix.ENOENT || err == unix.ENOTDIR {
			return 0, ErrNotFound
		}
		return 0, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return 0, ErrNotFound
	}
	return st.Size, nil
}

// Check is the check of a weights directory when LoadModel or LoadLoRA is accepted: the manifest and every file that the
// release lists are regular files of the directory. Their content is checked while the load runs (Verifier).
func (d *Dir) Check(rel *Release) error {
	if _, err := d.Regular(ManifestName); err != nil {
		return fmt.Errorf("%s: %w", ManifestName, err)
	}
	for _, f := range rel.Files {
		if _, err := d.Regular(f.Name); err != nil {
			return fmt.Errorf("%s: %w", f.Name, err)
		}
	}
	return nil
}

// openRegular opens a regular file of the directory for reading and returns it with its size; ErrNotFound as for Regular (there
// is no such file, or it is another kind of file, or a symbolic link). The open does not wait for anything: a FIFO that took the
// place of a file after the call was accepted would keep an ordinary open waiting for a process to open its other end, and the
// check, and the load with it, would not end. What the descriptor turns out to be is looked at with fstat, so it is the file
// that is read and not a name that may have changed. The descriptor is made an ordinary blocking one before it is returned (for
// a regular file the flag changes nothing).
func (d *Dir) openRegular(name string) (*os.File, int64, error) {
	if !goodFileName(name) {
		return nil, 0, ErrNotFound
	}
	fd, err := unix.Openat(d.fd, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, 0, ErrNotFound
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG {
		_ = unix.Close(fd)
		return nil, 0, ErrNotFound
	}
	if fl, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0); err == nil {
		_, _ = unix.FcntlInt(uintptr(fd), unix.F_SETFL, fl&^unix.O_NONBLOCK)
	}
	return os.NewFile(uintptr(fd), name), st.Size, nil
}

// readAll reads a regular file of the directory of at most max bytes; ErrNotFound as for Regular; tooLong is true if the file
// is longer.
func (d *Dir) readAll(name string, max int) (data []byte, tooLong bool, err error) {
	f, _, err := d.openRegular(name)
	if err != nil {
		return nil, false, err
	}
	defer f.Close()
	buf := make([]byte, max+1)
	n := 0
	for n < len(buf) {
		m, err := f.Read(buf[n:])
		n += m
		if err != nil {
			break
		}
	}
	if n > max {
		return buf[:max], true, nil
	}
	return buf[:n], false, nil
}
