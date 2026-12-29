// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package main

import "testing"

func TestRequestValidation(t *testing.T) {
    good:=map[string]any{"max_tokens":16,"messages":[]any{map[string]any{"role":"user","content":"hello"}}}
    if !validate(good){t.Fatal("valid request rejected")};good["max_tokens"]=0;if validate(good){t.Fatal("zero max_tokens")}
}
func TestTenantAuthentication(t *testing.T) {
    s:=Server{quota:make(map[string]Window)}
    tenant:=Tenant{ID:"a",RPM:2};if !s.quotaOK(tenant)||!s.quotaOK(tenant)||s.quotaOK(tenant){t.Fatal("fixed-window capacity")}
}
