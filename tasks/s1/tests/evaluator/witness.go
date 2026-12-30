package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync"
	"syscall"
	"unsafe"
)

func clock() int64 {
	var ts syscall.Timespec
	_, _, errno := syscall.Syscall(syscall.SYS_CLOCK_GETTIME, 1, uintptr(unsafe.Pointer(&ts)), 0)
	if errno != 0 {
		panic(errno)
	}
	return ts.Nano()
}

type counted struct {
	io.ReadCloser
	mark func(int)
}

func (c counted) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	if n > 0 {
		c.mark(n)
	}
	return n, err
}

func main() {
	log.SetOutput(os.Stderr)
	var output sync.Mutex
	sequence := 0
	emit := func(row map[string]any) {
		output.Lock()
		defer output.Unlock()
		row["ns"] = clock()
		if err := json.NewEncoder(os.Stdout).Encode(row); err != nil {
			panic(err)
		}
	}
	// The first firing alert is refused, and so is every other one while the evaluator
	// keeps this file in place.
	const outage = "/webhook/refuse"
	var alertLock sync.Mutex
	firstFiring := false
	http.HandleFunc("/alerts", func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(io.LimitReader(r.Body, 65536))
		var payload map[string]any
		if err != nil || json.Unmarshal(data, &payload) != nil {
			http.Error(w, "bad alert", 400)
			return
		}
		alertLock.Lock()
		defer alertLock.Unlock()
		status := 204
		if payload["state"] == "firing" {
			if _, err := os.Stat(outage); err == nil || !firstFiring {
				status = 503
			}
			firstFiring = true
		}
		emit(map[string]any{"kind":"alert", "status":status, "payload":payload, "wire":string(data),
			"peer":strings.Split(r.RemoteAddr, ":")[0]})
		w.WriteHeader(status)
	})
	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) { fmt.Fprintln(w, "ready") })
	for i := 1; i <= 5; i++ {
		node := fmt.Sprintf("d%d", i)
		target, err := url.Parse("http://" + node + ":8080")
		if err != nil {
			panic(err)
		}
		proxy := httputil.NewSingleHostReverseProxy(target)
		proxy.ModifyResponse = func(response *http.Response) error {
			if strings.Contains(response.Request.URL.Path, "/internal/repair/") && response.Body != nil {
				source := response.Request.Header.Get("X-S1-Witness-Source")
				response.Body = counted{response.Body, func(n int) {
					emit(map[string]any{"kind":"repair", "src":node, "dst":source, "bytes":n})
				}}
			}
			return nil
		}
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			address := strings.Split(r.RemoteAddr, ":")[0]
			path := r.URL.Path
			source := address
			r.Header.Set("X-S1-Witness-Source", source)
			if strings.Contains(path, "/internal/repair/") && r.Body != nil {
				r.Body = counted{r.Body, func(n int) {
					emit(map[string]any{"kind":"repair", "src":source, "dst":node, "bytes":n, "peer":address})
				}}
			}
			if path == "/internal/get" || path == "/internal/device" {
				output.Lock()
				sequence++
				id := sequence
				output.Unlock()
				emit(map[string]any{"kind":"ingress", "node":node, "path":path, "peer":address, "id":id})
			}
			proxy.ServeHTTP(w, r)
		})
		go func() { log.Fatal(http.ListenAndServe(fmt.Sprintf(":%d", 1800+i), handler)) }()
	}
	log.Fatal(http.ListenAndServe(":9099", nil))
}
