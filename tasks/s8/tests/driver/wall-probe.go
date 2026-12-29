package main

import (
	"bufio"
	"fmt"
	"os"
	"time"
)

func main() {
	requests := bufio.NewScanner(os.Stdin)
	for requests.Scan() {
		fmt.Println(time.Now().UnixNano())
	}
}
