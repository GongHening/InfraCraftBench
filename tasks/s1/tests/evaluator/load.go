package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"sync"
	"syscall"
	"time"
	"unsafe"
)

type demand struct {
	ID int `json:"id"`
	Offset int64 `json:"offset_ns"`
	Op string `json:"op"`
	Key string `json:"key"`
	Session string `json:"session"`
	Sequence string `json:"sequence"`
	WriteHash string `json:"write_hash"`
	Body json.RawMessage `json:"body"`
}

type reply struct {
	Status string `json:"status"`
	Code string `json:"code"`
	Definite *bool `json:"definite"`
	Retryable *bool `json:"retryable"`
	Version *string `json:"version"`
	Value *string `json:"value"`
}

func monotonic() int64 {
	var ts syscall.Timespec
	_, _, errno := syscall.Syscall(syscall.SYS_CLOCK_GETTIME, 1, uintptr(unsafe.Pointer(&ts)), 0)
	if errno != 0 {
		panic(errno)
	}
	return ts.Nano()
}

func hash(data []byte) string {
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}

func timedOut(err error) bool {
	var networkError net.Error
	return errors.As(err, &networkError) && networkError.Timeout()
}

func send(client *http.Client, endpoint string, task demand, due int64) map[string]any {
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(task.Body))
	if err != nil {
		log.Fatal(err)
	}
	req.Header.Set("Content-Type","application/json")
	req.Header.Set("X-Request-ID", strconv.Itoa(task.ID))
	start := monotonic()
	result, err := client.Do(req)
	var response reply
	status:=0
	var digest string
	if err != nil {
		response.Status = "info"
		response.Code = "CONNECTION"
		if timedOut(err) {
			response.Code = "TIMEOUT"
		}
	} else {
		status = result.StatusCode
		data, readErr := io.ReadAll(io.LimitReader(result.Body,(24<<20)+1))
		result.Body.Close()
		if timedOut(readErr) {
			response = reply{Status: "info", Code: "TIMEOUT"}
		} else if readErr != nil || len(data) > 24<<20 || json.Unmarshal(data, &response) != nil ||
			status != http.StatusOK || (response.Status != "ok" && response.Status != "error") ||
			(response.Status == "ok" && (response.Definite == nil || !*response.Definite || response.Retryable == nil || *response.Retryable)) {
			response = reply{Status: "error", Code: "PROTOCOL"}
		}
	}
	stop:=monotonic()
	if response.Value!=nil {
		data, err := base64.StdEncoding.Strict().DecodeString(*response.Value)
		if err != nil {
			response = reply{Status:"error", Code:"PROTOCOL"}
		} else {
			digest=hash(data)
		}
	}
	row:=map[string]any{
		"id":task.ID,"scheduled":due,"invoke":start,"return":stop,
		"op":task.Op,"key":task.Key,"status":response.Status,"code":response.Code,"http":status,
		"version":response.Version,"definite":response.Definite,"retryable":response.Retryable,
		"args_hash":hash(task.Body),
	}
	if digest!="" {
		row["value_hash"]=digest
	}
	if task.Session!="" {
		row["session"]=task.Session
		row["sequence"]=task.Sequence
		row["write_hash"]=task.WriteHash
	}
	return row
}

func load(path string) []demand {
	file,err := os.Open(path)
	if err != nil {
		log.Fatal(err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte,64<<10),1<<20)
	var tasks []demand
	for scanner.Scan() {
		var task demand
		if err := json.Unmarshal(scanner.Bytes(), &task); err != nil {
			log.Fatal(err)
		}
		tasks = append(tasks, task)
	}
	if err := scanner.Err(); err != nil {
		log.Fatal(err)
	}
	return tasks
}

func wait(due int64) {
	if duration := due-monotonic()-150_000; duration > 0 {
		time.Sleep(time.Duration(duration))
	}
	for monotonic() < due {}
}

func main() {
	if len(os.Args)!=3 {
		log.Fatal("usage: load schedule endpoint")
	}
	tasks := load(os.Args[1])
	fmt.Println("ready")
	var origin int64
	if _,err := fmt.Fscan(os.Stdin,&origin); err != nil {
		log.Fatal(err)
	}
	client := &http.Client{Transport:&http.Transport{
		MaxIdleConns:64,MaxIdleConnsPerHost:64,MaxConnsPerHost:64,
	}}
	defer client.CloseIdleConnections()
	var pending sync.WaitGroup
	var output sync.Mutex
	encoder:=json.NewEncoder(os.Stdout)
	slots:=make(chan struct{},64)
	for _,task:=range tasks {
		due:=origin+task.Offset
		wait(due)
		slots<-struct{}{}
		pending.Add(1)
		go func(task demand) {
			defer pending.Done()
			defer func(){<-slots}()
			row:=send(client,os.Args[2],task,due)
			output.Lock()
			defer output.Unlock()
			if err:=encoder.Encode(row);err!=nil{
				log.Fatal(err)
			}
		}(task)
	}
	pending.Wait()
}
