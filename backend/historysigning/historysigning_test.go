/*
Copyright 2026 The Dapr Authors
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at
    http://www.apache.org/licenses/LICENSE-2.0
Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package historysigning

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net/url"
	"testing"
	"time"

	"github.com/spiffe/go-spiffe/v2/svid/x509svid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/dapr/durabletask-go/api/protos"
	"github.com/dapr/kit/crypto/spiffe/signer"
	"github.com/dapr/kit/crypto/spiffe/trustanchors/fake"
)

func newTestSigner(t *testing.T, certDER []byte, key crypto.Signer, authorities ...*x509.Certificate) *signer.Signer {
	t.Helper()
	certs, err := x509.ParseCertificates(certDER)
	require.NoError(t, err)
	id, err := x509svid.IDFromCert(certs[0])
	require.NoError(t, err)
	source := &staticSVIDSource{svid: &x509svid.SVID{
		ID:           id,
		Certificates: certs,
		PrivateKey:   key,
	}}
	return signer.New(source, fake.New(authorities...))
}

// staticSVIDSource is a test implementation of x509svid.Source that returns
// a fixed SVID.
type staticSVIDSource struct {
	svid *x509svid.SVID
	err  error
}

func (s *staticSVIDSource) GetX509SVID() (*x509svid.SVID, error) {
	return s.svid, s.err
}

func parseCert(t *testing.T, der []byte) *x509.Certificate {
	t.Helper()
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return cert
}

func testEvents() []*protos.HistoryEvent {
	return []*protos.HistoryEvent{
		{
			EventId:   0,
			Timestamp: timestamppb.New(time.Date(2026, 3, 18, 12, 0, 0, 0, time.UTC)),
			EventType: &protos.HistoryEvent_WorkflowStarted{
				WorkflowStarted: &protos.WorkflowStartedEvent{},
			},
		},
		{
			EventId:   1,
			Timestamp: timestamppb.New(time.Date(2026, 3, 18, 12, 0, 1, 0, time.UTC)),
			EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{
					Name:  "TestWorkflow",
					Input: wrapperspb.String(`{"key":"value"}`),
					WorkflowInstance: &protos.WorkflowInstance{
						InstanceId:  "test-instance-1",
						ExecutionId: wrapperspb.String("exec-1"),
					},
				},
			},
		},
		{
			EventId:   2,
			Timestamp: timestamppb.New(time.Date(2026, 3, 18, 12, 0, 2, 0, time.UTC)),
			EventType: &protos.HistoryEvent_TaskScheduled{
				TaskScheduled: &protos.TaskScheduledEvent{
					Name:  "MyActivity",
					Input: wrapperspb.String(`"hello"`),
				},
			},
		},
	}
}

func marshalEvents(t *testing.T, events []*protos.HistoryEvent) [][]byte {
	t.Helper()
	raw := make([][]byte, len(events))
	for i, e := range events {
		b, err := MarshalEvent(e)
		require.NoError(t, err)
		raw[i] = b
	}
	return raw
}

// testCertValidity returns a validity window that covers the timestamps
// used by testEvents (2026-03-18).
func testCertValidity() (notBefore, notAfter time.Time) {
	return time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
}

func generateEd25519Cert(t *testing.T) ([]byte, ed25519.PrivateKey) {
	t.Helper()
	nb, na := testCertValidity()
	return generateEd25519CertWithValidity(t, nb, na)
}

func generateECDSACert(t *testing.T) ([]byte, *ecdsa.PrivateKey) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	nb, na := testCertValidity()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test"},
		NotBefore:    nb,
		NotAfter:     na,
		URIs:         []*url.URL{{Scheme: "spiffe", Host: "example.org", Path: "/ns/default/app-b"}},
	}

	certDER, err := x509.CreateCertificate(rand.Reader, template, template, &priv.PublicKey, priv)
	require.NoError(t, err)

	return certDER, priv
}

func generateRSACert(t *testing.T) ([]byte, *rsa.PrivateKey) {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	nb, na := testCertValidity()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test"},
		NotBefore:    nb,
		NotAfter:     na,
		URIs:         []*url.URL{{Scheme: "spiffe", Host: "example.org", Path: "/ns/default/app-c"}},
	}

	certDER, err := x509.CreateCertificate(rand.Reader, template, template, &priv.PublicKey, priv)
	require.NoError(t, err)

	return certDER, priv
}

func generateMLDSACert(t *testing.T, params mldsa.Parameters, spiffePath string) ([]byte, *mldsa.PrivateKey) {
	t.Helper()
	priv, err := mldsa.GenerateKey(params)
	require.NoError(t, err)

	nb, na := testCertValidity()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test"},
		NotBefore:    nb,
		NotAfter:     na,
		URIs:         []*url.URL{{Scheme: "spiffe", Host: "example.org", Path: spiffePath}},
	}

	certDER, err := x509.CreateCertificate(rand.Reader, template, template, priv.Public(), priv)
	require.NoError(t, err)

	return certDER, priv
}

func TestEventsDigestDeterminism(t *testing.T) {
	events := testEvents()
	raw := marshalEvents(t, events)

	d1 := EventsDigest(raw)
	d2 := EventsDigest(raw)

	assert.Equal(t, d1, d2, "digest must be deterministic")
}

func TestEventsDigestDiffersOnChange(t *testing.T) {
	events := testEvents()
	d1 := EventsDigest(marshalEvents(t, events))

	// Mutate an event
	events[1].GetExecutionStarted().Name = "DifferentWorkflow"
	d2 := EventsDigest(marshalEvents(t, events))

	assert.NotEqual(t, d1, d2, "digest must change when events change")
}

func TestSignAndVerifyEd25519(t *testing.T) {
	certDER, priv := generateEd25519Cert(t)
	events := testEvents()
	raw := marshalEvents(t, events)

	tc := newTestSigner(t, certDER, priv, parseCert(t, certDER))

	result, err := Sign(tc, SignOptions{
		RawEvents:       raw,
		StartEventIndex: 0,
		ExistingCerts:   nil,
	})
	require.NoError(t, err)
	require.NotNil(t, result.NewCert)
	assert.Equal(t, uint64(0), result.CertificateIndex)

	// Verify
	certs := []*protos.SigningCertificate{result.NewCert}
	err = VerifySignature(tc, result.Signature, certs, raw, nil)
	require.NoError(t, err)
}

func TestSignAndVerifyECDSA(t *testing.T) {
	certDER, priv := generateECDSACert(t)
	events := testEvents()
	raw := marshalEvents(t, events)

	tc := newTestSigner(t, certDER, priv, parseCert(t, certDER))

	result, err := Sign(tc, SignOptions{
		RawEvents:       raw,
		StartEventIndex: 0,
		ExistingCerts:   nil,
	})
	require.NoError(t, err)

	certs := []*protos.SigningCertificate{result.NewCert}
	err = VerifySignature(tc, result.Signature, certs, raw, nil)
	require.NoError(t, err)
}

func TestSignAndVerifyRSA(t *testing.T) {
	certDER, priv := generateRSACert(t)
	events := testEvents()
	raw := marshalEvents(t, events)

	tc := newTestSigner(t, certDER, priv, parseCert(t, certDER))

	result, err := Sign(tc, SignOptions{
		RawEvents:       raw,
		StartEventIndex: 0,
		ExistingCerts:   nil,
	})
	require.NoError(t, err)

	certs := []*protos.SigningCertificate{result.NewCert}
	err = VerifySignature(tc, result.Signature, certs, raw, nil)
	require.NoError(t, err)
}

func TestSignChainAndVerify(t *testing.T) {
	certDER, priv := generateEd25519Cert(t)
	events := testEvents()
	raw := marshalEvents(t, events)

	tc := newTestSigner(t, certDER, priv, parseCert(t, certDER))

	// Sign first 2 events
	result1, err := Sign(tc, SignOptions{
		RawEvents:       raw[:2],
		StartEventIndex: 0,
		ExistingCerts:   nil,
	})
	require.NoError(t, err)

	certs := []*protos.SigningCertificate{result1.NewCert}

	// Sign remaining event, chained to first
	result2, err := Sign(tc, SignOptions{
		RawEvents:            raw[2:],
		StartEventIndex:      2,
		PreviousSignatureRaw: result1.RawSignature,
		ExistingCerts:        certs,
	})
	require.NoError(t, err)
	assert.Nil(t, result2.NewCert, "cert should be reused")
	assert.Equal(t, uint64(0), result2.CertificateIndex)

	// Verify chain
	rawSigs := [][]byte{result1.RawSignature, result2.RawSignature}
	_, err = VerifyChain(VerifyChainOptions{RawSignatures: rawSigs, Certs: certs, AllRawEvents: raw, Signer: tc})
	require.NoError(t, err)
}

func TestCertificateRotation(t *testing.T) {
	certDER1, priv1 := generateEd25519Cert(t)
	certDER2, priv2 := generateEd25519Cert(t)
	events := testEvents()
	raw := marshalEvents(t, events)

	cert1 := parseCert(t, certDER1)
	cert2 := parseCert(t, certDER2)
	tc1 := newTestSigner(t, certDER1, priv1, cert1, cert2)

	// Sign with first cert
	result1, err := Sign(tc1, SignOptions{
		RawEvents:       raw[:2],
		StartEventIndex: 0,
		ExistingCerts:   nil,
	})
	require.NoError(t, err)
	require.NotNil(t, result1.NewCert)

	certs := []*protos.SigningCertificate{result1.NewCert}

	// Sign with second cert (rotation)
	tc2 := newTestSigner(t, certDER2, priv2, cert1, cert2)

	result2, err := Sign(tc2, SignOptions{
		RawEvents:            raw[2:],
		StartEventIndex:      2,
		PreviousSignatureRaw: result1.RawSignature,
		ExistingCerts:        certs,
	})
	require.NoError(t, err)
	require.NotNil(t, result2.NewCert, "new cert should be added on rotation")
	assert.Equal(t, uint64(1), result2.CertificateIndex)

	certs = append(certs, result2.NewCert)

	// Verify chain — use tc2 which has both CAs in its trust bundle.
	rawSigs := [][]byte{result1.RawSignature, result2.RawSignature}
	_, err = VerifyChain(VerifyChainOptions{RawSignatures: rawSigs, Certs: certs, AllRawEvents: raw, Signer: tc2})
	require.NoError(t, err)
}

func TestTamperedHistoryDetection(t *testing.T) {
	certDER, priv := generateEd25519Cert(t)
	events := testEvents()
	raw := marshalEvents(t, events)

	tc := newTestSigner(t, certDER, priv, parseCert(t, certDER))

	result, err := Sign(tc, SignOptions{
		RawEvents:       raw,
		StartEventIndex: 0,
		ExistingCerts:   nil,
	})
	require.NoError(t, err)

	certs := []*protos.SigningCertificate{result.NewCert}

	// Tamper with an event's raw bytes
	events[1].GetExecutionStarted().Name = "TamperedWorkflow"
	raw[1], err = MarshalEvent(events[1])
	require.NoError(t, err)

	err = VerifySignature(tc, result.Signature, certs, raw, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "events digest mismatch")
}

func TestTruncatedChainDetection(t *testing.T) {
	certDER, priv := generateEd25519Cert(t)
	events := testEvents()
	raw := marshalEvents(t, events)

	tc := newTestSigner(t, certDER, priv, parseCert(t, certDER))

	result1, err := Sign(tc, SignOptions{
		RawEvents:       raw[:2],
		StartEventIndex: 0,
		ExistingCerts:   nil,
	})
	require.NoError(t, err)

	certs := []*protos.SigningCertificate{result1.NewCert}

	result2, err := Sign(tc, SignOptions{
		RawEvents:            raw[2:],
		StartEventIndex:      2,
		PreviousSignatureRaw: result1.RawSignature,
		ExistingCerts:        certs,
	})
	require.NoError(t, err)

	// Try to verify chain with first signature removed — fails because
	// the second signature has a non-nil previousSignatureDigest at index 0.
	rawSigs := [][]byte{result2.RawSignature}
	_, err = VerifyChain(VerifyChainOptions{RawSignatures: rawSigs, Certs: certs, AllRawEvents: raw, Signer: tc})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "root signature")
}

func TestWrongCertificateIndex(t *testing.T) {
	// Sign with cert A, then verify with cert B at the same index.
	// The cryptographic verification should fail because the public key
	// doesn't match.
	certDER1, priv1 := generateEd25519Cert(t)
	certDER2, _ := generateEd25519Cert(t)

	events := testEvents()
	raw := marshalEvents(t, events)

	cert1 := parseCert(t, certDER1)
	cert2 := parseCert(t, certDER2)
	tc := newTestSigner(t, certDER1, priv1, cert1, cert2)

	result, err := Sign(tc, SignOptions{
		RawEvents:       raw,
		StartEventIndex: 0,
		ExistingCerts:   nil,
	})
	require.NoError(t, err)

	// Replace the certificate at index 0 with a different cert's DER.
	// The signature was produced with cert1's key, but we tell the verifier
	// that the cert at index 0 is cert2.
	wrongCerts := []*protos.SigningCertificate{{Certificate: certDER2}}
	err = VerifySignature(tc, result.Signature, wrongCerts, raw, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "signature verification failed")
}

func generateEd25519CertWithValidity(t *testing.T, notBefore, notAfter time.Time) ([]byte, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test"},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		URIs:         []*url.URL{{Scheme: "spiffe", Host: "example.org", Path: "/ns/default/app-a"}},
	}

	certDER, err := x509.CreateCertificate(rand.Reader, template, template, pub, priv)
	require.NoError(t, err)

	return certDER, priv
}

func TestCertificateExpiredAtEventTime(t *testing.T) {
	// Certificate expired before events were created.
	certDER, priv := generateEd25519CertWithValidity(t,
		time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC),
	)

	events := testEvents() // events have timestamps in 2026
	raw := marshalEvents(t, events)

	tc := newTestSigner(t, certDER, priv, parseCert(t, certDER))

	result, err := Sign(tc, SignOptions{
		RawEvents:       raw,
		StartEventIndex: 0,
	})
	require.NoError(t, err)

	certs := []*protos.SigningCertificate{result.NewCert}
	err = VerifySignature(tc, result.Signature, certs, raw, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "certificate not valid at event time")
}

func TestCertificateNotYetValidAtEventTime(t *testing.T) {
	// Certificate validity starts after the events were created.
	certDER, priv := generateEd25519CertWithValidity(t,
		time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2031, 1, 1, 0, 0, 0, 0, time.UTC),
	)

	events := testEvents() // events have timestamps in 2026
	raw := marshalEvents(t, events)

	tc := newTestSigner(t, certDER, priv, parseCert(t, certDER))

	result, err := Sign(tc, SignOptions{
		RawEvents:       raw,
		StartEventIndex: 0,
	})
	require.NoError(t, err)

	certs := []*protos.SigningCertificate{result.NewCert}
	err = VerifySignature(tc, result.Signature, certs, raw, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "certificate not valid at event time")
}

func TestCertificateValidAtEventTime(t *testing.T) {
	// Certificate validity window covers the event timestamps.
	certDER, priv := generateEd25519CertWithValidity(t,
		time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
	)

	events := testEvents() // events have timestamps in 2026
	raw := marshalEvents(t, events)

	tc := newTestSigner(t, certDER, priv, parseCert(t, certDER))

	result, err := Sign(tc, SignOptions{
		RawEvents:       raw,
		StartEventIndex: 0,
	})
	require.NoError(t, err)

	certs := []*protos.SigningCertificate{result.NewCert}
	err = VerifySignature(tc, result.Signature, certs, raw, nil)
	require.NoError(t, err)
}

func TestSignatureDigestDeterminism(t *testing.T) {
	rawSig := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9}

	d1 := SignatureDigest(rawSig)
	d2 := SignatureDigest(rawSig)
	assert.Equal(t, d1, d2)
}

func TestEventsDigestWithMapFields(t *testing.T) {
	events := []*protos.HistoryEvent{
		{
			EventId:   0,
			Timestamp: timestamppb.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
			EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{
					Name: "test",
					Tags: map[string]string{
						"zebra":  "z",
						"alpha":  "a",
						"middle": "m",
					},
				},
			},
		},
	}

	raw := marshalEvents(t, events)
	d1 := EventsDigest(raw)

	// Re-marshal and check determinism
	raw2 := marshalEvents(t, events)
	d2 := EventsDigest(raw2)
	assert.Equal(t, d1, d2)
}

func TestEventsDigestIncludesUnknownFields(t *testing.T) {
	// Simulate forward compatibility: an event with an unknown field
	// (from a newer proto version) must be included in the digest.
	event := &protos.HistoryEvent{
		EventId:   5,
		Timestamp: timestamppb.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
		EventType: &protos.HistoryEvent_WorkflowStarted{
			WorkflowStarted: &protos.WorkflowStartedEvent{},
		},
	}

	raw, err := MarshalEvent(event)
	require.NoError(t, err)

	d1 := EventsDigest([][]byte{raw})

	// Append an unknown field (field 999, varint 42) to the raw bytes.
	// This simulates what the state store would contain if a newer binary
	// wrote an event with a field this binary doesn't know about.
	tampered := make([]byte, len(raw))
	copy(tampered, raw)
	tampered = protowire.AppendTag(tampered, 999, protowire.VarintType)
	tampered = protowire.AppendVarint(tampered, 42)

	d2 := EventsDigest([][]byte{tampered})
	assert.NotEqual(t, d1, d2, "unknown fields must affect the digest")
}

func TestRawBytesRoundTrip(t *testing.T) {
	// Verify that signing raw bytes and then verifying the same raw bytes
	// works even after the events are deserialized and re-serialized
	// (as long as deterministic marshaling is used).
	certDER, priv := generateEd25519Cert(t)
	events := testEvents()
	raw := marshalEvents(t, events)

	tc := newTestSigner(t, certDER, priv, parseCert(t, certDER))

	result, err := Sign(tc, SignOptions{
		RawEvents:       raw,
		StartEventIndex: 0,
	})
	require.NoError(t, err)

	// Simulate read from store: unmarshal then re-marshal deterministically
	roundTripped := make([][]byte, len(raw))
	for i, b := range raw {
		var e protos.HistoryEvent
		require.NoError(t, proto.Unmarshal(b, &e))
		roundTripped[i], err = MarshalEvent(&e)
		require.NoError(t, err)
	}

	certs := []*protos.SigningCertificate{result.NewCert}
	err = VerifySignature(tc, result.Signature, certs, roundTripped, nil)
	require.NoError(t, err)
}

// generateCACert creates a self-signed CA certificate and returns its DER
// bytes, parsed certificate, and private key.
func generateCACert(t *testing.T) ([]byte, *x509.Certificate, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	nb, na := testCertValidity()
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Test CA"},
		NotBefore:             nb,
		NotAfter:              na,
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}

	caDER, err := x509.CreateCertificate(rand.Reader, template, template, pub, priv)
	require.NoError(t, err)

	ca, err := x509.ParseCertificate(caDER)
	require.NoError(t, err)

	return caDER, ca, priv
}

// generateLeafCertSignedByCA creates a leaf certificate signed by the given CA.
func generateLeafCertSignedByCA(t *testing.T, ca *x509.Certificate, caKey ed25519.PrivateKey) ([]byte, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	nb, na := testCertValidity()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "test leaf"},
		NotBefore:    nb,
		NotAfter:     na,
		URIs:         []*url.URL{{Scheme: "spiffe", Host: "example.org", Path: "/ns/default/app-a"}},
	}

	leafDER, err := x509.CreateCertificate(rand.Reader, template, ca, pub, caKey)
	require.NoError(t, err)

	return leafDER, priv
}

func TestSignAndVerifyWithCertChain(t *testing.T) {
	// Create CA and leaf signed by CA.
	caDER, ca, caKey := generateCACert(t)
	leafDER, leafPriv := generateLeafCertSignedByCA(t, ca, caKey)

	// Build chain: leaf + CA concatenated DER.
	chainDER := append(leafDER, caDER...)

	events := testEvents()
	raw := marshalEvents(t, events)

	tc := newTestSigner(t, chainDER, leafPriv, ca)

	result, err := Sign(tc, SignOptions{
		RawEvents:       raw,
		StartEventIndex: 0,
	})
	require.NoError(t, err)
	require.NotNil(t, result.NewCert)

	// The stored certificate should be the full chain.
	assert.Equal(t, chainDER, result.NewCert.GetCertificate())

	// Verification should succeed — parseCertificateChainDER extracts the leaf.
	certs := []*protos.SigningCertificate{result.NewCert}
	err = VerifySignature(tc, result.Signature, certs, raw, nil)
	require.NoError(t, err)
}

func TestSignChainVerifyWithCertChain(t *testing.T) {
	// Full signing chain with certificate chains (leaf+CA).
	caDER, ca, caKey := generateCACert(t)
	leafDER, leafPriv := generateLeafCertSignedByCA(t, ca, caKey)
	chainDER := append(leafDER, caDER...)

	events := testEvents()
	raw := marshalEvents(t, events)

	tc := newTestSigner(t, chainDER, leafPriv, ca)

	// Sign first batch.
	result1, err := Sign(tc, SignOptions{
		RawEvents:       raw[:2],
		StartEventIndex: 0,
	})
	require.NoError(t, err)

	certs := []*protos.SigningCertificate{result1.NewCert}

	// Sign second batch chained to first — cert should be reused.
	result2, err := Sign(tc, SignOptions{
		RawEvents:            raw[2:],
		StartEventIndex:      2,
		PreviousSignatureRaw: result1.RawSignature,
		ExistingCerts:        certs,
	})
	require.NoError(t, err)
	assert.Nil(t, result2.NewCert, "cert chain should be reused")
	assert.Equal(t, uint64(0), result2.CertificateIndex)

	rawSigs := [][]byte{result1.RawSignature, result2.RawSignature}
	_, err = VerifyChain(VerifyChainOptions{RawSignatures: rawSigs, Certs: certs, AllRawEvents: raw, Signer: tc})
	require.NoError(t, err)
}

func TestCertificateRotationWithChains(t *testing.T) {
	// Two different CAs, each signing a leaf. Simulate rotation between them.
	caDER1, ca1, caKey1 := generateCACert(t)
	leafDER1, leafPriv1 := generateLeafCertSignedByCA(t, ca1, caKey1)
	chainDER1 := append(leafDER1, caDER1...)

	caDER2, ca2, caKey2 := generateCACert(t)
	leafDER2, leafPriv2 := generateLeafCertSignedByCA(t, ca2, caKey2)
	chainDER2 := append(leafDER2, caDER2...)

	events := testEvents()
	raw := marshalEvents(t, events)

	tc1 := newTestSigner(t, chainDER1, leafPriv1, ca1, ca2)

	result1, err := Sign(tc1, SignOptions{
		RawEvents:       raw[:2],
		StartEventIndex: 0,
	})
	require.NoError(t, err)
	require.NotNil(t, result1.NewCert)

	certs := []*protos.SigningCertificate{result1.NewCert}

	// Rotate to second identity.
	tc2 := newTestSigner(t, chainDER2, leafPriv2, ca1, ca2)

	result2, err := Sign(tc2, SignOptions{
		RawEvents:            raw[2:],
		StartEventIndex:      2,
		PreviousSignatureRaw: result1.RawSignature,
		ExistingCerts:        certs,
	})
	require.NoError(t, err)
	require.NotNil(t, result2.NewCert, "rotation should produce a new cert entry")
	assert.Equal(t, uint64(1), result2.CertificateIndex)

	certs = append(certs, result2.NewCert)

	rawSigs := [][]byte{result1.RawSignature, result2.RawSignature}
	_, err = VerifyChain(VerifyChainOptions{RawSignatures: rawSigs, Certs: certs, AllRawEvents: raw, Signer: tc2})
	require.NoError(t, err)
}

func TestSignWithIntermediateCertChain(t *testing.T) {
	// Root CA -> Intermediate CA -> Leaf, stored as leaf+intermediate+root.
	rootPub, rootPriv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	nb, na := testCertValidity()
	rootTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Root CA"},
		NotBefore:             nb,
		NotAfter:              na,
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	rootDER, err := x509.CreateCertificate(rand.Reader, rootTemplate, rootTemplate, rootPub, rootPriv)
	require.NoError(t, err)
	rootCert, err := x509.ParseCertificate(rootDER)
	require.NoError(t, err)

	intermPub, intermPriv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	intermTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: "Intermediate CA"},
		NotBefore:             nb,
		NotAfter:              na,
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	intermDER, err := x509.CreateCertificate(rand.Reader, intermTemplate, rootCert, intermPub, rootPriv)
	require.NoError(t, err)
	intermCert, err := x509.ParseCertificate(intermDER)
	require.NoError(t, err)

	leafPub, leafPriv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	leafTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(3),
		Subject:      pkix.Name{CommonName: "leaf"},
		NotBefore:    nb,
		NotAfter:     na,
		URIs:         []*url.URL{{Scheme: "spiffe", Host: "example.org", Path: "/ns/default/app-a"}},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, intermCert, leafPub, intermPriv)
	require.NoError(t, err)

	// Chain: leaf + intermediate + root
	var chainDER []byte
	chainDER = append(chainDER, leafDER...)
	chainDER = append(chainDER, intermDER...)
	chainDER = append(chainDER, rootDER...)

	events := testEvents()
	raw := marshalEvents(t, events)

	tc := newTestSigner(t, chainDER, leafPriv, rootCert)

	result, err := Sign(tc, SignOptions{
		RawEvents:       raw,
		StartEventIndex: 0,
	})
	require.NoError(t, err)
	require.NotNil(t, result.NewCert)

	// Verify — the leaf's public key should be used for verification.
	certs := []*protos.SigningCertificate{result.NewCert}
	err = VerifySignature(tc, result.Signature, certs, raw, nil)
	require.NoError(t, err)
}

func TestVerifyChainContiguityGap(t *testing.T) {
	certDER, priv := generateEd25519Cert(t)
	events := testEvents()
	raw := marshalEvents(t, events)

	tc := newTestSigner(t, certDER, priv, parseCert(t, certDER))

	// Sign events [0,1) and [2,3) — skipping event 1.
	result1, err := Sign(tc, SignOptions{
		RawEvents:       raw[:1],
		StartEventIndex: 0,
	})
	require.NoError(t, err)

	certs := []*protos.SigningCertificate{result1.NewCert}

	result2, err := Sign(tc, SignOptions{
		RawEvents:            raw[2:3],
		StartEventIndex:      2, // gap: should be 1
		PreviousSignatureRaw: result1.RawSignature,
		ExistingCerts:        certs,
	})
	require.NoError(t, err)

	rawSigs := [][]byte{result1.RawSignature, result2.RawSignature}
	_, err = VerifyChain(VerifyChainOptions{RawSignatures: rawSigs, Certs: certs, AllRawEvents: raw, Signer: tc})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "expected start event index")
}

func TestVerifyChainCoverageShort(t *testing.T) {
	certDER, priv := generateEd25519Cert(t)
	events := testEvents()
	raw := marshalEvents(t, events)

	tc := newTestSigner(t, certDER, priv, parseCert(t, certDER))

	// Only sign the first 2 events, but pass all 3 to VerifyChain.
	result, err := Sign(tc, SignOptions{
		RawEvents:       raw[:2],
		StartEventIndex: 0,
	})
	require.NoError(t, err)

	certs := []*protos.SigningCertificate{result.NewCert}
	rawSigs := [][]byte{result.RawSignature}
	_, err = VerifyChain(VerifyChainOptions{RawSignatures: rawSigs, Certs: certs, AllRawEvents: raw, Signer: tc})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "signatures cover events")
}

func TestVerifyChainEmptyNoEvents(t *testing.T) {
	_, err := VerifyChain(VerifyChainOptions{})
	require.NoError(t, err)
}

func TestVerifyChainEmptyWithEvents(t *testing.T) {
	_, err := VerifyChain(VerifyChainOptions{AllRawEvents: [][]byte{{1}}})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no signatures but")
}

func TestVerifyChainWithTrustAnchors(t *testing.T) {
	caDER, ca, caKey := generateCACert(t)
	leafDER, leafPriv := generateLeafCertSignedByCA(t, ca, caKey)
	chainDER := append(leafDER, caDER...)

	events := testEvents()
	raw := marshalEvents(t, events)

	tc := newTestSigner(t, chainDER, leafPriv, ca)

	result, err := Sign(tc, SignOptions{
		RawEvents:       raw,
		StartEventIndex: 0,
	})
	require.NoError(t, err)

	certs := []*protos.SigningCertificate{result.NewCert}
	rawSigs := [][]byte{result.RawSignature}

	// Verify with the correct CA as trust anchor — should pass.
	_, err = VerifyChain(VerifyChainOptions{
		RawSignatures: rawSigs,
		Certs:         certs,
		AllRawEvents:  raw,
		Signer:        tc,
	})
	require.NoError(t, err)
}

func TestVerifyChainWithWrongTrustAnchor(t *testing.T) {
	caDER, ca, caKey := generateCACert(t)
	leafDER, leafPriv := generateLeafCertSignedByCA(t, ca, caKey)
	chainDER := append(leafDER, caDER...)

	// Create a different CA that did NOT sign the leaf.
	_, wrongCA, _ := generateCACert(t)

	events := testEvents()
	raw := marshalEvents(t, events)

	// Use the correct trust bundle for signing, but wrong one for verification.
	tcSign := newTestSigner(t, chainDER, leafPriv, ca)

	result, err := Sign(tcSign, SignOptions{
		RawEvents:       raw,
		StartEventIndex: 0,
	})
	require.NoError(t, err)

	certs := []*protos.SigningCertificate{result.NewCert}
	rawSigs := [][]byte{result.RawSignature}

	// Verify with the wrong CA — should fail.
	tcVerify := newTestSigner(t, chainDER, leafPriv, wrongCA)
	_, err = VerifyChain(VerifyChainOptions{
		RawSignatures: rawSigs,
		Certs:         certs,
		AllRawEvents:  raw,
		Signer:        tcVerify,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "chain-of-trust verification failed for certificate index 0")
}

func TestVerifyChainWithIntermediateAndTrustAnchor(t *testing.T) {
	// Root CA -> Intermediate -> Leaf, trust anchor is root.
	rootPub, rootPriv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	nb, na := testCertValidity()
	rootTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Root CA"},
		NotBefore:             nb,
		NotAfter:              na,
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	rootDER, err := x509.CreateCertificate(rand.Reader, rootTemplate, rootTemplate, rootPub, rootPriv)
	require.NoError(t, err)
	rootCert, err := x509.ParseCertificate(rootDER)
	require.NoError(t, err)

	intermPub, intermPriv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	intermTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: "Intermediate"},
		NotBefore:             nb,
		NotAfter:              na,
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	intermDER, err := x509.CreateCertificate(rand.Reader, intermTemplate, rootCert, intermPub, rootPriv)
	require.NoError(t, err)
	intermCert, err := x509.ParseCertificate(intermDER)
	require.NoError(t, err)

	leafPub, leafPriv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	leafTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(3),
		Subject:      pkix.Name{CommonName: "leaf"},
		NotBefore:    nb,
		NotAfter:     na,
		URIs:         []*url.URL{{Scheme: "spiffe", Host: "example.org", Path: "/ns/default/app-a"}},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, intermCert, leafPub, intermPriv)
	require.NoError(t, err)

	// Chain: leaf + intermediate (root is the trust anchor, not in chain)
	var chainDER []byte
	chainDER = append(chainDER, leafDER...)
	chainDER = append(chainDER, intermDER...)

	events := testEvents()
	raw := marshalEvents(t, events)

	tc := newTestSigner(t, chainDER, leafPriv, rootCert)

	result, err := Sign(tc, SignOptions{
		RawEvents:       raw,
		StartEventIndex: 0,
	})
	require.NoError(t, err)

	certs := []*protos.SigningCertificate{result.NewCert}
	rawSigs := [][]byte{result.RawSignature}

	// Verify with root as trust anchor — should pass via intermediate chain.
	_, err = VerifyChain(VerifyChainOptions{
		RawSignatures: rawSigs,
		Certs:         certs,
		AllRawEvents:  raw,
		Signer:        tc,
	})
	require.NoError(t, err)
}

func TestSignErrors(t *testing.T) {
	events := testEvents()
	raw := marshalEvents(t, events)
	opts := SignOptions{
		RawEvents:       raw,
		StartEventIndex: 0,
	}

	t.Run("source error", func(t *testing.T) {
		// SVID source that returns an error.
		source := &staticSVIDSource{err: errors.New("svid unavailable")}
		s := signer.New(source, nil)
		_, err := Sign(s, opts)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to sign")
	})

	t.Run("no certificates", func(t *testing.T) {
		// SVID source that returns no certificates.
		source := &staticSVIDSource{svid: &x509svid.SVID{
			Certificates: nil,
			PrivateKey:   ed25519.NewKeyFromSeed(make([]byte, 32)),
		}}
		s := signer.New(source, nil)
		_, err := Sign(s, opts)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "no certificates")
	})

	t.Run("empty raw events", func(t *testing.T) {
		certDER, priv := generateEd25519Cert(t)
		tc := newTestSigner(t, certDER, priv, parseCert(t, certDER))
		_, err := Sign(tc, SignOptions{})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "raw events must not be empty")
	})
}

func TestVerifyChainCertTrustCacheWindow(t *testing.T) {
	// Verifies that the cert trust cache uses a [min, max] time window.
	// We create 5 signatures with the same cert at event times:
	//   T1=Jan, T2=Mar, T3=Feb (within [T1,T2] so cached), T4=Apr (after max, re-verify), T5=Mar (within [T1,T4] so cached).
	// The cert and CA are valid 2025-2027 to cover all event times.
	//
	// We instrument this by counting that chain-of-trust verification
	// succeeds for all signatures — the cache is an optimisation but the
	// end result must be the same.
	certDER, priv := generateEd25519CertWithValidity(t,
		time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
	)
	cert := parseCert(t, certDER)
	tc := newTestSigner(t, certDER, priv, cert)

	timestamps := []time.Time{
		time.Date(2026, 1, 15, 0, 0, 0, 0, time.UTC), // T1: Jan
		time.Date(2026, 3, 15, 0, 0, 0, 0, time.UTC), // T2: Mar (extends max)
		time.Date(2026, 2, 15, 0, 0, 0, 0, time.UTC), // T3: Feb (within [T1,T2], cached)
		time.Date(2026, 4, 15, 0, 0, 0, 0, time.UTC), // T4: Apr (beyond max, re-verify)
		time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC),  // T5: Mar (within [T1,T4], cached)
	}

	// Create one event per signature, each with a different timestamp.
	events := make([]*protos.HistoryEvent, len(timestamps))
	for i, ts := range timestamps {
		events[i] = &protos.HistoryEvent{
			EventId:   int32(i),
			Timestamp: timestamppb.New(ts),
			EventType: &protos.HistoryEvent_WorkflowStarted{
				WorkflowStarted: &protos.WorkflowStartedEvent{},
			},
		}
	}
	raw := marshalEvents(t, events)

	// Sign each event individually, chaining to the previous.
	rawSigs := make([][]byte, len(events))
	certs := []*protos.SigningCertificate(nil)

	for i := range events {
		opts := SignOptions{
			RawEvents:       raw[i : i+1],
			StartEventIndex: uint64(i),
			ExistingCerts:   certs,
		}
		if i > 0 {
			opts.PreviousSignatureRaw = rawSigs[i-1]
		}
		result, err := Sign(tc, opts)
		require.NoError(t, err)
		rawSigs[i] = result.RawSignature
		if result.NewCert != nil {
			certs = append(certs, result.NewCert)
		}
	}

	// Full chain verification should succeed.
	_, err := VerifyChain(VerifyChainOptions{
		RawSignatures: rawSigs,
		Certs:         certs,
		AllRawEvents:  raw,
		Signer:        tc,
	})
	require.NoError(t, err)
}

func TestVerifyChainCertTrustCacheWindowExpiredBefore(t *testing.T) {
	// Cert is valid 2026-03 to 2026-05. Events at T1=Apr (valid),
	// T2=Feb (before NotBefore — should fail even though T1 was cached).
	// This ensures the cache doesn't incorrectly skip verification for
	// times before the window minimum.
	certDER, priv := generateEd25519CertWithValidity(t,
		time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC),
	)
	cert := parseCert(t, certDER)
	tc := newTestSigner(t, certDER, priv, cert)

	events := []*protos.HistoryEvent{
		{
			EventId:   0,
			Timestamp: timestamppb.New(time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)),
			EventType: &protos.HistoryEvent_WorkflowStarted{
				WorkflowStarted: &protos.WorkflowStartedEvent{},
			},
		},
		{
			EventId:   1,
			Timestamp: timestamppb.New(time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)),
			EventType: &protos.HistoryEvent_WorkflowStarted{
				WorkflowStarted: &protos.WorkflowStartedEvent{},
			},
		},
	}
	raw := marshalEvents(t, events)

	result1, err := Sign(tc, SignOptions{
		RawEvents:       raw[:1],
		StartEventIndex: 0,
	})
	require.NoError(t, err)

	certs := []*protos.SigningCertificate{result1.NewCert}

	result2, err := Sign(tc, SignOptions{
		RawEvents:            raw[1:],
		StartEventIndex:      1,
		PreviousSignatureRaw: result1.RawSignature,
		ExistingCerts:        certs,
	})
	require.NoError(t, err)

	rawSigs := [][]byte{result1.RawSignature, result2.RawSignature}

	// Should fail — the second event's timestamp is before the cert's NotBefore.
	_, err = VerifyChain(VerifyChainOptions{
		RawSignatures: rawSigs,
		Certs:         certs,
		AllRawEvents:  raw,
		Signer:        tc,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "certificate not valid at event time")
}
