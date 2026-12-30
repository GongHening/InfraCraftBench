// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package tenant

import (
	"net/http"
	"strings"
	"testing"
)

func TestAuthorize(t *testing.T) {
	const a, b = "sk-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "sk-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	d, err := NewDirectory([]Tenant{{"acme", "active", a}, {"paused", "suspended", b}})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		values []string
		want   int
	}{
		{[]string{"Bearer " + a}, 200},
		{[]string{"bearer " + a}, 200},
		{[]string{"BEARER " + a}, 200},
		{[]string{"Bearer " + b}, 403},
		{nil, 401},
		{[]string{""}, 401},
		{[]string{"Bearer"}, 401},
		{[]string{"Bearer "}, 401},
		{[]string{a}, 401},
		{[]string{"Basic " + a}, 401},
		{[]string{"Bearer  " + a}, 401},
		{[]string{"Bearer\t" + a}, 401},
		{[]string{"Bearer " + a + " "}, 401},
		{[]string{"Bearer " + a[:len(a)-1]}, 401},
		{[]string{"Bearer " + a + "a"}, 401},
		{[]string{"Bearer " + strings.ToUpper(a)}, 401},
		{[]string{"Bearer active"}, 401},
		{[]string{"Bearer " + a, "Bearer " + a}, 401},
		{[]string{"Bearer " + a + ", Bearer " + a}, 401},
	} {
		if got := d.Authorize(http.Header{"Authorization": c.values}); got != c.want {
			t.Errorf("%q: %d, want %d", c.values, got, c.want)
		}
	}
}

func TestNewDirectoryRefusesTenantsItCannotServe(t *testing.T) {
	for want, tenants := range map[string][]Tenant{
		"no tenants":         nil,
		"no id or no key":    {{"", "active", "k"}},
		"no key":             {{"acme", "active", ""}},
		"unknown status":     {{"acme", "closed", "k"}},
		"key of another":     {{"acme", "active", "k"}, {"globex", "suspended", "k"}},
		`status "Suspended"`: {{"acme", "Suspended", "k"}},
	} {
		if _, err := NewDirectory(tenants); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%+v: %v, want an error with %q", tenants, err, want)
		}
	}
}
