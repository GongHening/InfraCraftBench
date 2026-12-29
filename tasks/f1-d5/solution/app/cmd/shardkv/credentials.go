package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"time"
)

func loadTransport(directory string) (*tls.Config, error) {
	if directory == "" {
		return nil, nil
	}
	authorities, err := os.ReadFile(filepath.Join(directory, "ca.crt"))
	if err != nil {
		return nil, err
	}
	trust := x509.NewCertPool()
	if !trust.AppendCertsFromPEM(authorities) {
		return nil, errors.New("invalid trust certificate")
	}
	identity, err := tls.LoadX509KeyPair(filepath.Join(directory, "tls.crt"), filepath.Join(directory, "tls.key"))
	if err != nil {
		return nil, err
	}
	protocols := []string{"idd-storage/1"}
	if binaryVersion == 2 {
		protocols = []string{"idd-storage/2", "idd-storage/1"}
	}
	return &tls.Config{Certificates: []tls.Certificate{identity}, RootCAs: trust, ClientCAs: trust, NextProtos: protocols,
		ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13}, nil
}

func (s *Service) dialInternal(address string, timeout time.Duration) (net.Conn, error) {
	if s.transport == nil {
		return net.DialTimeout("tcp", address, timeout)
	}
	return tls.DialWithDialer(&net.Dialer{Timeout: timeout}, "tcp", address, s.transport)
}

func (s *Service) secureRPC(listener net.Listener) net.Listener {
	if s.transport == nil {
		return listener
	}
	security := s.transport.Clone()
	security.VerifyConnection = func(state tls.ConnectionState) error {
		if len(state.PeerCertificates) == 0 {
			return errors.New("missing RPC identity")
		}
		if _, ok := s.hosts[state.PeerCertificates[0].Subject.CommonName]; !ok {
			return errors.New("RPC requires a storage role certificate")
		}
		return nil
	}
	return tls.NewListener(listener, security)
}

func (s *Service) secureKVP(listener net.Listener, router bool) net.Listener {
	if s.transport == nil {
		return listener
	}
	if len(s.inv.Gateways) == 0 {
		return tls.NewListener(listener, s.transport)
	}
	security := s.transport.Clone()
	security.VerifyConnection = func(state tls.ConnectionState) error {
		if len(state.PeerCertificates) == 0 {
			return errors.New("missing private KVP identity")
		}
		identity := state.PeerCertificates[0].Subject.CommonName
		if router {
			if s.hosts[identity].Role == "data" || slices.Contains(s.inv.Gateways, identity) {
				return nil
			}
		} else if identity == s.self.ID {
			return nil
		}
		return errors.New("private KVP identity is outside the listener scope")
	}
	return tls.NewListener(listener, security)
}
