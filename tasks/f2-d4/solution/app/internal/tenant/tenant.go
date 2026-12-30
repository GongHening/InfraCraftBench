// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package tenant decides who may use the chat completion API (interfaces/tenancy.md).
package tenant

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
)

const (
	active    = "active"
	suspended = "suspended"

	scheme = "Bearer "
)

// Tenant is an entry of config.tenants of the inventory.
type Tenant struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	APIKey string `json:"api_key"`
}

// Directory finds the tenant of an API key. The tenants of a deployment never change.
type Directory struct {
	status map[string]string // by API key
}

// NewDirectory refuses tenants whose keys could not be told apart, or whose status it does not know.
func NewDirectory(tenants []Tenant) (*Directory, error) {
	if len(tenants) == 0 {
		return nil, errors.New("tenant: the deployment has no tenants")
	}
	d := &Directory{status: make(map[string]string, len(tenants))}
	for _, t := range tenants {
		switch {
		case t.ID == "" || t.APIKey == "":
			return nil, errors.New("tenant: a tenant has no id or no key")
		case t.Status != active && t.Status != suspended:
			return nil, fmt.Errorf("tenant: %s has the unknown status %q", t.ID, t.Status)
		case d.status[t.APIKey] != "":
			return nil, fmt.Errorf("tenant: %s has the key of another tenant", t.ID)
		}
		d.status[t.APIKey] = t.Status
	}
	return d, nil
}

// Authorize answers for the Authorization header of a request: 200, 401 when it does not name a tenant, and 403 when it names a
// suspended one. The value is the scheme in any mix of letters, one space and the key.
func (d *Directory) Authorize(h http.Header) int {
	values := h.Values("Authorization")
	if len(values) != 1 || len(values[0]) < len(scheme) || !strings.EqualFold(values[0][:len(scheme)], scheme) {
		return http.StatusUnauthorized
	}
	switch d.status[values[0][len(scheme):]] {
	case active:
		return http.StatusOK
	case suspended:
		return http.StatusForbidden
	}
	return http.StatusUnauthorized
}
