package compat

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// replaceFile writes `data` to `path` through a rename, as certificate managers do.
func replaceFile(t *testing.T, path string, data []byte) {
	t.Helper()
	next := path + ".next"
	require.NoError(t, os.WriteFile(next, data, 0600))
	require.NoError(t, os.Rename(next, path))
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	return data
}

// installTLS copies the identity and the CA bundle `ca` over the files of `target`.
func installTLS(t *testing.T, target, from testTLS, ca []byte) {
	t.Helper()
	replaceFile(t, target.ca, ca)
	replaceFile(t, target.key, readFile(t, from.key))
	replaceFile(t, target.cert, readFile(t, from.cert))
}

// trusting returns `config` with the CAs in `bundle` as its roots.
func trusting(t *testing.T, config *tls.Config, bundle []byte) *tls.Config {
	t.Helper()
	pool := x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM(bundle))
	config = config.Clone()
	config.RootCAs = pool
	return config
}

// servedIssuer returns the issuer of the certificate that a new handshake with `address` sees.
func servedIssuer(address string, config *tls.Config) (string, error) {
	conn, err := tls.Dial("tcp", strings.TrimPrefix(address, "https://"), config)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	return conn.ConnectionState().PeerCertificates[0].Issuer.CommonName, nil
}

// rejected tells whether `address` refuses the client certificate of `config`. With TLS 1.3 the
// refusal arrives after the client's handshake, as an alert on the first read. The read also
// receives session tickets for a session cache in `config`.
func rejected(address string, config *tls.Config) bool {
	conn, err := tls.Dial("tcp", strings.TrimPrefix(address, "https://"), config)
	if err != nil {
		return true
	}
	defer conn.Close()
	if conn.SetReadDeadline(time.Now().Add(500*time.Millisecond)) != nil {
		return false
	}
	_, err = conn.Read(make([]byte, 1))
	var timeout net.Error
	return err != nil && !(errors.As(err, &timeout) && timeout.Timeout())
}

func requireServed(t *testing.T, address string, config *tls.Config, issuer string) {
	t.Helper()
	require.Eventually(t, func() bool {
		got, err := servedIssuer(address, config)
		return err == nil && got == issuer
	}, 10*time.Second, 100*time.Millisecond, "%s does not serve a certificate of %s", address, issuer)
}

// TestTLSCertificateReload rotates the client and peer certificates, keys, and CAs of a running
// three-member cluster to a new CA. New handshakes use the new files, open connections keep
// working, a bad file keeps the previous identity, and the peers reconnect without an election.
func TestTLSCertificateReload(t *testing.T) {
	var client, peer testTLS
	c := newClusterConfigured(t, 3, func(c *cluster) {
		configureTLS(c, true, true, true)
		client = testTLS{ca: filepath.Join(c.root, "client-ca.pem"), cert: filepath.Join(c.root, "client-cert.pem"),
			key: filepath.Join(c.root, "client-key.pem"), config: c.tlsClient}
		peer = testTLS{ca: filepath.Join(c.root, "peer-ca.pem"), cert: filepath.Join(c.root, "peer-cert.pem"),
			key: filepath.Join(c.root, "peer-key.pem"), config: c.httpClient.Transport.(*http.Transport).TLSClientConfig}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	// This client keeps its connection, made with the first CA, through the whole rotation.
	open := tlsClient(t, c.addresses[:1], c.tlsClient)
	_, err := open.Put(ctx, "rotation", "before")
	require.NoError(t, err)
	status, err := open.Status(ctx, c.addresses[0])
	require.NoError(t, err)
	term := status.RaftTerm

	next := t.TempDir()
	newClient := makeTLS(t, next, "client2", "root")
	newPeer := makeTLS(t, next, "peer2", "peer")
	clientBundle := append(readFile(t, client.ca), readFile(t, newClient.ca)...)
	peerBundle := append(readFile(t, peer.ca), readFile(t, newPeer.ca)...)
	// A client with identities of both CAs offers the one that the listener's CA hints name.
	both := func(first, second testTLS) *tls.Config {
		config := trusting(t, first.config, clientBundle)
		config.Certificates = append(config.Certificates, second.config.Certificates...)
		return config
	}
	_, err = tlsClient(t, c.addresses[:1], both(newClient, client)).Put(ctx, "rotation", "second identity")
	require.NoError(t, err)
	// This client caches TLS sessions of the first CA.
	resumed := trusting(t, client.config, clientBundle)
	resumed.ClientSessionCache = tls.NewLRUClientSessionCache(4)

	// Trust both CAs, then switch every member to an identity of the new CA.
	installTLS(t, client, newClient, clientBundle)
	installTLS(t, peer, newPeer, peerBundle)
	rotatedClient := trusting(t, newClient.config, clientBundle)
	rotatedPeer := trusting(t, newPeer.config, peerBundle)
	for i := range c.addresses {
		requireServed(t, c.addresses[i], rotatedClient, "client2 CA")
		requireServed(t, c.peerAddresses[i], rotatedPeer, "peer2 CA")
	}
	_, err = open.Put(ctx, "rotation", "during")
	require.NoError(t, err)
	rotated := tlsClient(t, c.addresses, rotatedClient)
	_, err = rotated.Put(ctx, "rotation", "new identity")
	require.NoError(t, err)

	// A broken certificate keeps the previous identity and logs an error. Only a handshake checks
	// the files.
	replaceFile(t, client.cert, []byte("not a certificate"))
	require.Eventually(t, func() bool {
		issuer, err := servedIssuer(c.addresses[0], rotatedClient)
		require.NoError(t, err)
		require.Equal(t, "client2 CA", issuer)
		data, _ := os.ReadFile(filepath.Join(c.root, "node-1.log"))
		return strings.Contains(string(data), "cannot reload TLS files")
	}, 10*time.Second, 100*time.Millisecond)
	requireServed(t, c.addresses[0], rotatedClient, "client2 CA")
	replaceFile(t, client.cert, readFile(t, newClient.cert))

	require.False(t, rejected(c.addresses[0], resumed))

	// Drop the old CA. Old client certificates fail new handshakes, but the open connection works.
	replaceFile(t, client.ca, readFile(t, newClient.ca))
	replaceFile(t, peer.ca, readFile(t, newPeer.ca))
	c.httpClient = &http.Client{Timeout: 12 * time.Second, Transport: &http.Transport{TLSClientConfig: newPeer.config}}
	require.Eventually(t, func() bool {
		return rejected(c.addresses[0], resumed)
	}, 10*time.Second, 100*time.Millisecond, "a client certificate of the old CA still connects")
	_, err = open.Put(ctx, "rotation", "after")
	require.NoError(t, err)
	_, err = tlsClient(t, c.addresses[:1], both(client, newClient)).Put(ctx, "rotation", "second identity")
	require.NoError(t, err)

	// Restart a follower. The other members dial it with their reloaded peer identities, and it
	// trusts only the new CA.
	leader := c.leader()
	follower := leader%3 + 1
	c.stop(follower)
	c.start(follower)
	restarted := tlsClient(t, c.addresses[follower-1:follower], newClient.config)
	put, err := rotated.Put(ctx, "rotation", "replicated")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		attempt, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		got, err := restarted.Get(attempt, "rotation", clientv3.WithSerializable())
		return err == nil && got.Header.Revision >= put.Header.Revision && len(got.Kvs) == 1 &&
			string(got.Kvs[0].Value) == "replicated"
	}, 20*time.Second, 100*time.Millisecond, "the restarted follower did not catch up")
	for _, endpoint := range c.addresses {
		status, err := rotated.Status(ctx, endpoint)
		require.NoError(t, err)
		require.Equal(t, term, status.RaftTerm, "the rotation caused an election")
	}
}
