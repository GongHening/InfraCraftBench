// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package replica

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"kvref/internal/raftlog"
	"kvref/support/wallclock"
)

// ClockAnchor gives all terms of every group on this node one time base.
// time.Time retains a monotonic reading within the process. The durable
// origin and Linux uptime carry that reading across a process restart.
type ClockAnchor struct {
	sampled time.Time
	unixNS  int64
}

func (anchor ClockAnchor) termClock(now wallclock.Reading, lastLogTs int64) (int64, time.Time) {
	if anchor.sampled.IsZero() {
		return max(now.WallNS, lastLogTs), now.Instant
	}
	return max(anchor.unixNS+int64(now.Instant.Sub(anchor.sampled)), lastLogTs), now.Instant
}

// OpenClock samples the local kernel's uptime (10 ms resolution) once at
// startup. Reuse the original calibration only for the same kernel boot.
func OpenClock(dir string) (ClockAnchor, error) {
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return ClockAnchor{}, err
	}
	for attempt := 0; attempt < 5; attempt++ {
		before := time.Now()
		raw, err := os.ReadFile("/proc/uptime")
		if err != nil {
			return ClockAnchor{}, err
		}
		now, err := wallclock.Read()
		if err != nil {
			return ClockAnchor{}, err
		}
		if elapsed := now.Instant.Sub(before); elapsed > 5*time.Millisecond {
			continue
		}
		field, _, _ := bytes.Cut(raw, []byte(" "))
		seconds, err := strconv.ParseFloat(string(field), 64)
		if err != nil {
			return ClockAnchor{}, err
		}
		return restoreClock(dir, boot, int64(seconds*1e9), now)
	}
	return ClockAnchor{}, errors.New("could not sample uptime accurately")
}

func restoreClock(dir string, boot []byte, uptimeNS int64, now wallclock.Reading) (ClockAnchor, error) {
	path := filepath.Join(dir, "clock-base")
	data, err := os.ReadFile(path)
	if err == nil {
		if len(data) != 12+len(boot) || crc32.ChecksumIEEE(data[4:]) != binary.BigEndian.Uint32(data) {
			return ClockAnchor{}, &raftlog.CorruptionError{File: path, Why: "invalid clock calibration"}
		}
		if bytes.Equal(data[12:], boot) {
			origin := int64(binary.BigEndian.Uint64(data[4:]))
			return ClockAnchor{now.Instant, origin + uptimeNS}, nil
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return ClockAnchor{}, err
	}
	payload := binary.BigEndian.AppendUint64(nil, uint64(now.WallNS-uptimeNS))
	payload = append(payload, boot...)
	data = binary.BigEndian.AppendUint32(nil, crc32.ChecksumIEEE(payload))
	temp := path + ".new"
	f, err := os.OpenFile(temp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return ClockAnchor{}, err
	}
	if _, err = f.Write(append(data, payload...)); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil || closeErr != nil {
		return ClockAnchor{}, errors.Join(err, closeErr)
	}
	return ClockAnchor{now.Instant, now.WallNS}, os.Rename(temp, path)
}
