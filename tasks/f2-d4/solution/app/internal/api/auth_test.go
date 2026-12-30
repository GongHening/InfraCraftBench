// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"testing"
	"time"
)

// A request without a valid key, or with the key of a suspended tenant, ends at the door: nothing of it reaches the tokenizer or the
// engine, whatever is wrong with the rest of it and whether the server is ready or not.
func TestAuthorization(t *testing.T) {
	h := newHarness(t)
	for _, c := range []struct {
		name  string
		lines []string
		code  int
	}{
		{"no header", nil, 401},
		{"no scheme", []string{"Authorization: " + activeKey}, 401},
		{"another scheme", []string{"Authorization: Basic " + activeKey}, 401},
		{"no key", []string{"Authorization: Bearer"}, 401},
		{"two spaces", []string{"Authorization: Bearer  " + activeKey}, 401},
		{"an unknown key", []string{"Authorization: Bearer " + activeKey[:len(activeKey)-1] + "x"}, 401},
		{"a longer key", []string{"Authorization: Bearer " + activeKey + "a"}, 401},
		{"two headers", []string{"Authorization: Bearer " + activeKey, "Authorization: Bearer " + activeKey}, 401},
		{"a suspended tenant", []string{"Authorization: Bearer " + suspendedKey}, 403},
		{"an active tenant", []string{"Authorization: Bearer " + activeKey}, 200},
		{"the scheme in other letters", []string{"authorization: bEARER " + activeKey}, 200},
	} {
		for _, body := range []string{userBody("Hi", ""), `not json`} {
			calls, jobs := h.tok.callCount(), h.eng.submitted()
			conn := h.dial()
			conn.send(bareRequest(chatPath, c.lines, body))
			resp, b := conn.response(5 * time.Second)
			want := c.code
			if want == 200 && body == `not json` {
				want = 400
			}
			if resp.StatusCode != want {
				t.Errorf("%s: %d %q, want %d", c.name, resp.StatusCode, b, want)
			}
			if want == 200 {
				continue
			}
			if h.tok.callCount() != calls || h.eng.submitted() != jobs {
				t.Errorf("%s: a request that was refused has been processed", c.name)
			}
			typ, param, code, _ := errorObject(t, reply{body: b})
			switch {
			case want == 401 && (typ != "invalid_request_error" || param != nil || code != "invalid_api_key" || resp.Header.Get("WWW-Authenticate") != "Bearer"):
				t.Errorf("%s: %q, headers %v", c.name, b, resp.Header)
			case want == 403 && (typ != "permission_error" || param != nil || code != "tenant_suspended"):
				t.Errorf("%s: %q", c.name, b)
			}
		}
	}
}
