package ns

import (
	"errors"
	"strings"
	"unicode/utf8"

	"lattice.local/meta/internal/lmp"
)

func components(path string) ([]string, error) {
	if path == "/" {
		return nil, nil
	}
	if !strings.HasPrefix(path, "/") || !utf8.ValidString(path) {
		return nil, StInval
	}
	parts := strings.Split(path[1:], "/")
	for _, p := range parts {
		if err := ValidName(p); err != nil {
			return nil, err
		}
	}
	return parts, nil
}

func (s *Service) resolve(parts []string) (*Inode, error) {
	ino := RootIno
	if len(parts) > 0 && parts[0] == ".lattice" {
		id := stageID(parts)
		if id == "" {
			return nil, StNoEnt
		}
		stage, err := s.getStage(id)
		if err != nil {
			return nil, err
		}
		if stage.Token != "" {
			return nil, StNoEnt
		}
		ino, parts = stage.Ino, parts[3:]
	}
	for _, p := range parts {
		if _, _, err := s.getDir(ino); err != nil {
			return nil, err
		}
		d, _, err := s.getDentry(ino, p)
		if err != nil {
			return nil, err
		}
		ino = d.Ino
	}
	node, _, err := s.getInode(ino)
	return node, err
}

func (s *Service) parent(parts []string) (uint64, string, error) {
	if len(parts) == 0 {
		return 0, "", StBusy
	}
	node, err := s.resolve(parts[:len(parts)-1])
	if err != nil {
		return 0, "", err
	}
	if !node.IsDir() {
		return 0, "", StNotDir
	}
	return node.Ino, parts[len(parts)-1], nil
}

// Resolve both paths and their ancestry against the same committed namespace.
func (s *Service) pathCall(a lmp.Args) ([]lmp.Value, error) {
	code, e1 := a.Uint(0)
	sess, e2 := a.Str(1)
	path, e3 := a.Str(2)
	if err := firstErr(e1, e2, e3); err != nil {
		return nil, err
	}
	first, err := components(path)
	if err != nil {
		return nil, err
	}
	if err := s.requireSession(sess); err != nil {
		return nil, err
	}
	op := uint16(code)
	if op == OpStage {
		name, err := a.Str(3)
		if err != nil {
			return nil, err
		}
		return s.stage(sess, first, name)
	}
	firstStage := stageID(first)
	if op == OpPublish {
		if len(first) != 3 || firstStage == "" {
			return nil, StNoEnt
		}
		raw, e := a.Str(3)
		token, e2 := a.Str(4)
		if err := firstErr(e, e2); err != nil {
			return nil, err
		}
		return s.publish(firstStage, raw, token)
	}
	private := len(first) > 0 && first[0] == ".lattice"
	if op == OpClone {
		dst, err := a.Str(3)
		if err != nil {
			return nil, err
		}
		second, err := components(dst)
		if err != nil {
			return nil, err
		}
		if private || len(second) < 4 || stageID(second) == "" {
			return nil, StPerm
		}
		return s.clone(first, second)
	}
	if private && firstStage == "" && op != OpLookup {
		return nil, StPerm
	}
	if private && len(first) == 3 && op == OpRmdir {
		return nil, s.removeStage(firstStage, false)
	}
	var second []string
	if op == OpLink || op == OpRename {
		dst, e := a.Str(3)
		if e != nil {
			return nil, e
		}
		second, err = components(dst)
		if err != nil {
			return nil, err
		}
		secondStage := stageID(second)
		secondPrivate := len(second) > 0 && second[0] == ".lattice"
		if (private || secondPrivate) && (firstStage == "" || firstStage != secondStage || len(first) == 3 || len(second) == 3) {
			return nil, StPerm
		}
	}
	if op == OpLookup || op == OpReadDir {
		node, err := s.resolve(first)
		if err != nil {
			return nil, err
		}
		if op == OpLookup {
			return AttrList(node), nil
		}
		if !node.IsDir() {
			return nil, StNotDir
		}
		var entries []lmp.Value
		cursor := ""
		for {
			page, err := s.readDir(node.Ino, cursor, 1024)
			if err != nil {
				return nil, err
			}
			entries = append(entries, page[0].([]lmp.Value)...)
			cursor = page[1].(string)
			if cursor == "" {
				break
			}
		}
		return entries, nil
	}
	if len(first) == 0 {
		if op == OpMkdir || op == OpCreate {
			return nil, StExists
		}
		if op == OpLink {
			return nil, StPerm
		}
		if op == OpOpen {
			return nil, StIsDir
		}
		return nil, StBusy
	}
	p, n, err := s.parent(first)
	if err != nil {
		return nil, err
	}
	switch op {
	case OpCreate, OpMkdir:
		mode, e := a.Uint(3)
		if e != nil {
			return nil, e
		}
		if op == OpCreate {
			return s.create(sess, p, n, uint32(mode))
		}
		return s.mkdir(sess, p, n, uint32(mode))
	case OpUnlink:
		return s.unlink(sess, p, n)
	case OpRmdir:
		return s.rmdir(sess, p, n)
	case OpOpen:
		flags, e := a.Uint(3)
		mode, e2 := a.Uint(4)
		if err := firstErr(e, e2); err != nil {
			return nil, err
		}
		d, _, err := s.getDentry(p, n)
		if errors.Is(err, StNoEnt) && flags&0x40 != 0 {
			attr, e := s.create(sess, p, n, uint32(mode))
			if e != nil {
				return nil, e
			}
			return s.open(sess, attr[0].(uint64), flags)
		}
		if err != nil {
			return nil, err
		}
		return s.open(sess, d.Ino, flags)
	case OpLink, OpRename:
		source, _, err := s.getDentry(p, n)
		if err != nil {
			return nil, err
		}
		if op == OpLink && source.Type == "d" {
			return nil, StPerm
		}
		dp, dn, err := s.parent(second)
		if err != nil {
			return nil, err
		}
		if op == OpLink {
			return s.link(sess, source.Ino, dp, dn)
		}
		return s.rename(sess, p, n, dp, dn)
	}
	return nil, StInval
}
