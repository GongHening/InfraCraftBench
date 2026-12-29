// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"net/http"
	"strconv"
)

// The error types and codes that are the same in every variant (openai-subset.md Section 10). The types of the 503 and of the
// 500 and the error event come from params.json (Errors.Overloaded, Errors.Internal).
const (
	typeInvalid       = "invalid_request_error"
	codeModelNotFound = "model_not_found"
	codeContextLength = "context_length_exceeded"
)

// apiError is one error response: the status and the error object {"message", "type", "param", "code"}.
type apiError struct {
	status int
	typ    string
	msg    string // human-readable; not part of the contract
	param  string // the request member that caused a 400 or 404; "" is written as null
	code   string // "" is written as null
}

func badRequest(param, msg string) *apiError {
	return &apiError{status: http.StatusBadRequest, typ: typeInvalid, param: param, msg: msg}
}

func tooLarge(limit int64) *apiError {
	return &apiError{status: http.StatusRequestEntityTooLarge, typ: typeInvalid, msg: "the request body is larger than " + strconv.FormatInt(limit, 10) + " bytes"}
}

func modelNotFound(model string) *apiError {
	return &apiError{status: http.StatusNotFound, typ: typeInvalid, param: "model", code: codeModelNotFound, msg: "The model '" + model + "' does not exist"}
}

func contextLengthExceeded(prompt, maxTokens, limit int) *apiError {
	return &apiError{
		status: http.StatusBadRequest, typ: typeInvalid, param: "messages", code: codeContextLength,
		msg: "prompt_tokens + max_tokens = " + strconv.Itoa(prompt+maxTokens) + " exceeds " + strconv.Itoa(limit),
	}
}

// appendObject appends the error object.
func (e *apiError) appendObject(dst []byte) []byte {
	dst = append(dst, `{"message":`...)
	dst = appendJSONString(dst, e.msg)
	dst = append(dst, `,"type":`...)
	dst = appendJSONString(dst, e.typ)
	dst = append(dst, `,"param":`...)
	dst = appendNullableString(dst, e.param)
	dst = append(dst, `,"code":`...)
	dst = appendNullableString(dst, e.code)
	return append(dst, '}')
}

// appendBody appends the body of the error response: {"error": <error object>}.
func (e *apiError) appendBody(dst []byte) []byte {
	dst = append(dst, `{"error":`...)
	dst = e.appendObject(dst)
	return append(dst, '}')
}

func appendNullableString(dst []byte, s string) []byte {
	if s == "" {
		return append(dst, "null"...)
	}
	return appendJSONString(dst, s)
}

// writeError answers with the error: its status, Content-Type application/json, an explicit Content-Length and, on a 503,
// Retry-After: 1 (openai-subset.md Section 2.2).
func writeError(w http.ResponseWriter, e *apiError) {
	body := e.appendBody(make([]byte, 0, 192))
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	if e.status == http.StatusServiceUnavailable {
		h.Set("Retry-After", "1")
	}
	w.WriteHeader(e.status)
	_, _ = w.Write(body)
}
