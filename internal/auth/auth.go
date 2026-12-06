// Package auth protects the gRPC data API with a shared bearer token.
//
// It is one secret for the whole deployment: clients present it, and so do the
// cluster's nodes when they talk to each other (Raft messages, membership,
// forwarded requests). There are no users or roles.
//
// What it does and does not give you:
//
//   - It stops anyone who can reach the port but does not hold the token from
//     reading or writing data, joining the cluster, or injecting Raft messages.
//   - It does not encrypt. The token and the data cross the network in clear
//     text, so on an untrusted network it needs to run behind TLS (a tunnel,
//     a service mesh, or a TLS-terminating proxy). Without TLS an attacker who
//     can watch the traffic can read the token.
//
// A deployment that sets no token behaves exactly as before: no checks.
package auth

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"os"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// MinTokenLen is the shortest token LoadTokenFile accepts. GenerateToken makes
// 64 characters.
const MinTokenLen = 32

const header = "authorization"
const scheme = "Bearer "

// GenerateToken returns 256 random bits, hex encoded.
func GenerateToken() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

// WriteTokenFile creates path holding a fresh token, readable by its owner
// only. It refuses to overwrite an existing file, so a typo cannot destroy the
// token a running cluster depends on.
func WriteTokenFile(path string) (string, error) {
	tok, err := GenerateToken()
	if err != nil {
		return "", err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", err
	}
	if _, err := f.WriteString(tok + "\n"); err != nil {
		f.Close()
		os.Remove(path)
		return "", err
	}
	return tok, f.Close()
}

// LoadTokenFile reads a token from path. Tokens come from files, never from
// command-line flags, which any local user can read in the process list. A
// file that other users can read is refused, as ssh does with private keys.
func LoadTokenFile(path string) (string, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if !fi.Mode().IsRegular() {
		return "", fmt.Errorf("auth: %s is not a regular file", path)
	}
	if fi.Mode().Perm()&0o077 != 0 {
		return "", fmt.Errorf("auth: %s is readable by other users (mode %o); run: chmod 600 %s", path, fi.Mode().Perm(), path)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	tok := strings.TrimSpace(string(b))
	if len(tok) < MinTokenLen {
		return "", fmt.Errorf("auth: token in %s is too short (%d characters, need at least %d); make one with `lodestone auth-token`", path, len(tok), MinTokenLen)
	}
	return tok, nil
}

// ServerOptions returns the gRPC options that require token on every call,
// unary and streaming. An empty token returns nothing: auth is off.
func ServerOptions(token string) []grpc.ServerOption {
	if token == "" {
		return nil
	}
	want := []byte(token)
	check := func(ctx context.Context) error {
		md, _ := metadata.FromIncomingContext(ctx)
		for _, v := range md.Get(header) {
			if strings.HasPrefix(v, scheme) &&
				subtle.ConstantTimeCompare([]byte(v[len(scheme):]), want) == 1 {
				return nil
			}
		}
		// The same answer whether the token was missing or wrong.
		return status.Error(codes.Unauthenticated, "missing or invalid auth token")
	}
	return []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			if err := check(ctx); err != nil {
				return nil, err
			}
			return h(ctx, req)
		}),
		grpc.ChainStreamInterceptor(func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			if err := check(ss.Context()); err != nil {
				return err
			}
			return h(srv, ss)
		}),
	}
}

type perRPC struct{ token string }

func (p perRPC) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{header: scheme + p.token}, nil
}

// RequireTransportSecurity is false on purpose: Lodestone has no TLS of its own
// (see the package comment), and gRPC would otherwise refuse to send the token.
func (perRPC) RequireTransportSecurity() bool { return false }

// DialOption makes a client present token on every call. An empty token
// returns a no-op option.
func DialOption(token string) grpc.DialOption {
	if token == "" {
		return grpc.EmptyDialOption{}
	}
	return grpc.WithPerRPCCredentials(perRPC{token})
}

// IsUnauthenticated reports whether err is the server refusing the token.
func IsUnauthenticated(err error) bool { return status.Code(err) == codes.Unauthenticated }
