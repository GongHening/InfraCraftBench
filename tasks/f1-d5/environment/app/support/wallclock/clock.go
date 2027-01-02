// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package wallclock supplies the application clock defined by interfaces/deploy.md.
package wallclock

import (
	"errors"
	"os"
	"strconv"
	"time"
)

var origin = time.Now()

// Reading keeps the time.Time used for elapsed intervals separate. Adding
// the wall offset to that time.Time would move its monotonic reading too.
type Reading struct {
	WallNS      int64
	MonotonicNS int64
	Instant     time.Time // for Sub, Since and local timers only
}

func Read() (Reading, error) {
	var offset int64
	if path := os.Getenv("F1D5_WALL_SOURCE"); path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return Reading{}, err
		}
		offset, err = strconv.ParseInt(string(data), 10, 64)
		if err != nil || strconv.FormatInt(offset, 10) != string(data) ||
			offset < -200000000 || offset > 200000000 {
			return Reading{}, errors.New("invalid F1D5_WALL_SOURCE offset")
		}
	}
	now := time.Now()
	return Reading{now.UnixNano() + offset, now.Sub(origin).Nanoseconds(), now}, nil
}

// UnixNano is for callers that cannot proceed without a valid wall clock.
func UnixNano() int64 {
	now, err := Read()
	if err != nil {
		panic(err)
	}
	return now.WallNS
}
