// Calibration only. Service decisions are observed separately over HTTP and KVP.
package main

import (
	"bufio"
	"fmt"
	"os"

	"calibration/wallclock"
)

func main() {
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		now, err := wallclock.Read()
		if err != nil {
			panic(err)
		}
		fmt.Println(now.WallNS, now.MonotonicNS)
	}
	if err := scanner.Err(); err != nil {
		panic(err)
	}
}
