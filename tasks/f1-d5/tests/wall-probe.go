package main

import (
	"encoding/json"
	"os"
	"time"
)

func main() {
	before := time.Now()
	time.Sleep(15 * time.Millisecond)
	after := time.Now()
	json.NewEncoder(os.Stdout).Encode(map[string]int64{
		"first_wall_ns": before.UnixNano(),
		"last_wall_ns":  after.UnixNano(),
		"elapsed_ns":    after.Sub(before).Nanoseconds(),
	})
}
