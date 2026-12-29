// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// API performs operator requests against one region's admin URL.
type API struct {
	client *http.Client
	key    string
}

// Response is a decoded HTTP response. Numbers are kept as json.Number so that 64-bit values never pass
// through float64; epochs are strings in the protocol anyway.
type Response struct {
	Status int
	Body   []byte
	JSON   map[string]any
}

func newAPI(cfg *Config) *API {
	return &API{client: &http.Client{Timeout: cfg.timeout()}, key: cfg.operatorKey}
}

func (a *API) do(method, url string, body any) (*Response, error) {
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		reader = bytes.NewReader(data)
	}
	request, err := http.NewRequest(method, url, reader)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Authorization", "Bearer "+a.key)
	request.Header.Set("Accept", "application/json")
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := a.client.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, err
	}
	result := &Response{Status: response.StatusCode, Body: data}
	if len(data) > 0 && strings.HasPrefix(response.Header.Get("Content-Type"), "application/json") {
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.UseNumber()
		var value map[string]any
		if err := decoder.Decode(&value); err != nil {
			return nil, fmt.Errorf("malformed JSON response: %w", err)
		}
		result.JSON = value
	}
	return result, nil
}

// Get issues a GET request.
func (a *API) Get(url string) (*Response, error) { return a.do(http.MethodGet, url, nil) }

// Post issues a POST request with a JSON body.
func (a *API) Post(url string, body any) (*Response, error) { return a.do(http.MethodPost, url, body) }

// errorCode returns the error code of a standard error body, or "".
func (r *Response) errorCode() string {
	if r.JSON == nil {
		return ""
	}
	inner, ok := r.JSON["error"].(map[string]any)
	if !ok {
		return ""
	}
	code, _ := inner["code"].(string)
	return code
}
