package main

import (
	"fmt"
	"time"

	"infracraftbench/simaccel/daemon/internal/saltio"
)

// The salt of a run reaches the process through a descriptor; reading it and protecting the process is shared with the fabric
// (internal/saltio). protectSecrets is a variable so that the tests can see that nothing is read when it fails.
var protectSecrets = protectSecretsNow

func protectSecretsNow() error { return saltio.ProtectNow() }

// readRunSalt protects the process (protectSecrets) and then reads the run salt from the descriptor. It fails closed: when
// the process cannot be protected the descriptor is neither read nor closed, and the caller ends the process.
func readRunSalt(fd int) ([16]byte, error) {
	if err := protectSecrets(); err != nil {
		return [16]byte{}, fmt.Errorf("cannot protect the run salt in this process: %w", err)
	}
	return saltio.Read(fd)
}

func readSalt(fd int) ([16]byte, error) { return saltio.Read(fd) }

func readSaltIdle(fd int, idle time.Duration) ([16]byte, error) { return saltio.ReadIdle(fd, idle) }

func decodeSalt(b []byte) ([16]byte, error) { return saltio.Decode(b) }

func wipe16(b *[16]byte) { saltio.Wipe(b) }
