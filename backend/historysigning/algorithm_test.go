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
	"crypto/mldsa"
	"crypto/x509"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/dapr/durabletask-go/api/protos"
	"github.com/dapr/kit/crypto/spiffe/signer"
)

const algMismatchErr = "does not match certificate key type"

var expectedAlgorithms = map[string]protos.SignatureAlgorithm{
	"Ed25519":   protos.SignatureAlgorithm_SIGNATURE_ALGORITHM_ED25519,
	"ECDSA":     protos.SignatureAlgorithm_SIGNATURE_ALGORITHM_ECDSA_SHA256_ASN1,
	"RSA":       protos.SignatureAlgorithm_SIGNATURE_ALGORITHM_RSA_PKCS1V15_SHA256,
	"ML-DSA-65": protos.SignatureAlgorithm_SIGNATURE_ALGORITHM_MLDSA65,
	"ML-DSA-87": protos.SignatureAlgorithm_SIGNATURE_ALGORITHM_MLDSA87,
}

// otherAlgorithms returns every non-zero enum value except own.
func otherAlgorithms(own protos.SignatureAlgorithm) []protos.SignatureAlgorithm {
	var out []protos.SignatureAlgorithm
	for v := range protos.SignatureAlgorithm_name {
		if a := protos.SignatureAlgorithm(v); a != own && a != protos.SignatureAlgorithm_SIGNATURE_ALGORITHM_UNSPECIFIED {
			out = append(out, a)
		}
	}
	return out
}

func marshalSig(t *testing.T, sig *protos.HistorySignature) []byte {
	t.Helper()
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(sig)
	require.NoError(t, err)
	return raw
}

func TestSignatureAlgorithm(t *testing.T) {
	for _, alg := range signingAlgorithms(t) {
		t.Run(alg.name, func(t *testing.T) {
			certDER, priv := alg.gen(t)
			s := newTestSigner(t, certDER, priv, parseCert(t, certDER))
			raw := marshalEvents(t, testEvents())
			want := expectedAlgorithms[alg.name]

			result, err := Sign(s, SignOptions{RawEvents: raw[:2]})
			require.NoError(t, err)
			certs := []*protos.SigningCertificate{result.NewCert}

			assert.Equal(t, want, result.Signature.GetAlgorithm())
			var stored protos.HistorySignature
			require.NoError(t, proto.Unmarshal(result.RawSignature, &stored))
			assert.Equal(t, want, stored.GetAlgorithm())
			require.NoError(t, VerifySignature(s, result.Signature, certs, raw, nil))

			// A signature written before the field existed has no algorithm.
			// Its bytes are what an older version stored, and a new signature
			// chains onto them.
			legacy := proto.Clone(result.Signature).(*protos.HistorySignature)
			legacy.Algorithm = protos.SignatureAlgorithm_SIGNATURE_ALGORITHM_UNSPECIFIED
			legacyRaw := marshalSig(t, legacy)
			assert.Less(t, len(legacyRaw), len(result.RawSignature))
			require.NoError(t, VerifySignature(s, legacy, certs, raw, nil))

			next, err := Sign(s, SignOptions{
				RawEvents:            raw[2:],
				StartEventIndex:      2,
				PreviousSignatureRaw: legacyRaw,
				ExistingCerts:        certs,
			})
			require.NoError(t, err)
			_, err = VerifyChain(VerifyChainOptions{
				RawSignatures: [][]byte{legacyRaw, next.RawSignature},
				Certs:         certs,
				AllRawEvents:  raw,
				Signer:        s,
			})
			require.NoError(t, err)

			for _, other := range otherAlgorithms(want) {
				altered := proto.Clone(next.Signature).(*protos.HistorySignature)
				altered.Algorithm = other

				err = VerifySignature(s, altered, certs, raw, nil)
				require.ErrorContains(t, err, algMismatchErr, other.String())

				// The newest signature in a chain is covered by no digest, so
				// only the certificate check catches this.
				_, err = VerifyChain(VerifyChainOptions{
					RawSignatures: [][]byte{legacyRaw, marshalSig(t, altered)},
					Certs:         certs,
					AllRawEvents:  raw,
					Signer:        s,
				})
				require.ErrorContains(t, err, algMismatchErr, other.String())
			}
		})
	}
}

func TestChildAttestationAlgorithm(t *testing.T) {
	for _, alg := range signingAlgorithms(t) {
		t.Run(alg.name, func(t *testing.T) {
			certDER, priv := alg.gen(t)
			s := newTestSigner(t, certDER, priv, parseCert(t, certDER))
			want := expectedAlgorithms[alg.name]

			att, certChain, err := BuildChildAttestation(s, ChildAttestationInput{
				ParentInstanceId:      testParentInstanceID,
				ParentTaskScheduledId: testParentTaskID,
				Input:                 wrapperspb.String("in"),
				Output:                wrapperspb.String("out"),
				TerminalStatus:        protos.TerminalStatus_TERMINAL_STATUS_COMPLETED,
			})
			require.NoError(t, err)
			assert.Equal(t, want, att.GetAlgorithm())

			verify := func(a protos.SignatureAlgorithm) error {
				c := proto.Clone(att).(*protos.ChildCompletionAttestation)
				c.Algorithm = a
				_, verr := VerifyChildAttestation(VerifyChildOptions{
					Attestation:                   c,
					SignerCertDER:                 certChain,
					EventTimestamp:                testEventTime(),
					ExpectedParentInstanceId:      testParentInstanceID,
					ExpectedParentTaskScheduledId: testParentTaskID,
					ClaimedInput:                  wrapperspb.String("in"),
					ClaimedOutput:                 wrapperspb.String("out"),
					Signer:                        s,
				})
				return verr
			}

			require.NoError(t, verify(want))
			require.NoError(t, verify(protos.SignatureAlgorithm_SIGNATURE_ALGORITHM_UNSPECIFIED))
			for _, other := range otherAlgorithms(want) {
				require.ErrorContains(t, verify(other), algMismatchErr, other.String())
			}
		})
	}
}

func TestActivityAttestationAlgorithm(t *testing.T) {
	for _, alg := range signingAlgorithms(t) {
		t.Run(alg.name, func(t *testing.T) {
			certDER, priv := alg.gen(t)
			s := newTestSigner(t, certDER, priv, parseCert(t, certDER))
			want := expectedAlgorithms[alg.name]

			att, certChain, err := BuildActivityAttestation(s, ActivityAttestationInput{
				ParentInstanceId:      testParentInstanceID,
				ParentTaskScheduledId: testParentTaskID,
				ActivityName:          testActivityName,
				Input:                 wrapperspb.String("in"),
				Output:                wrapperspb.String("out"),
				TerminalStatus:        protos.ActivityTerminalStatus_ACTIVITY_TERMINAL_STATUS_COMPLETED,
			})
			require.NoError(t, err)
			assert.Equal(t, want, att.GetAlgorithm())

			verify := func(a protos.SignatureAlgorithm) error {
				c := proto.Clone(att).(*protos.ActivityCompletionAttestation)
				c.Algorithm = a
				_, verr := VerifyActivityAttestation(VerifyActivityOptions{
					Attestation:                   c,
					SignerCertDER:                 certChain,
					EventTimestamp:                testEventTime(),
					ExpectedParentInstanceId:      testParentInstanceID,
					ExpectedParentTaskScheduledId: testParentTaskID,
					ExpectedActivityName:          testActivityName,
					ClaimedInput:                  wrapperspb.String("in"),
					ClaimedOutput:                 wrapperspb.String("out"),
					Signer:                        s,
				})
				return verr
			}

			require.NoError(t, verify(want))
			require.NoError(t, verify(protos.SignatureAlgorithm_SIGNATURE_ALGORITHM_UNSPECIFIED))
			for _, other := range otherAlgorithms(want) {
				require.ErrorContains(t, verify(other), algMismatchErr, other.String())
			}
		})
	}
}

// A history can hold signatures from identities with different key
// algorithms, for example after a sidecar restarts with an ML-DSA key.
func TestMixedAlgorithmChain(t *testing.T) {
	edDER, edKey := generateEd25519Cert(t)
	ml65DER, ml65Key := generateMLDSACert(t, mldsa.MLDSA65(), "/ns/default/app-a")
	ml87DER, ml87Key := generateMLDSACert(t, mldsa.MLDSA87(), "/ns/default/app-a")
	trusted := []*x509.Certificate{parseCert(t, edDER), parseCert(t, ml65DER), parseCert(t, ml87DER)}
	signers := []*signer.Signer{
		newTestSigner(t, edDER, edKey, trusted...),
		newTestSigner(t, ml65DER, ml65Key, trusted...),
		newTestSigner(t, ml87DER, ml87Key, trusted...),
	}
	want := []protos.SignatureAlgorithm{
		protos.SignatureAlgorithm_SIGNATURE_ALGORITHM_ED25519,
		protos.SignatureAlgorithm_SIGNATURE_ALGORITHM_MLDSA65,
		protos.SignatureAlgorithm_SIGNATURE_ALGORITHM_MLDSA87,
	}
	raw := marshalEvents(t, testEvents())
	require.Len(t, raw, len(signers))

	var (
		rawSigs [][]byte
		certs   []*protos.SigningCertificate
	)
	for i, s := range signers {
		var prev []byte
		if i > 0 {
			prev = rawSigs[i-1]
		}
		res, err := Sign(s, SignOptions{
			RawEvents:            raw[i : i+1],
			StartEventIndex:      uint64(i),
			PreviousSignatureRaw: prev,
			ExistingCerts:        certs,
		})
		require.NoError(t, err)
		require.NotNil(t, res.NewCert)
		assert.Equal(t, want[i], res.Signature.GetAlgorithm())
		rawSigs = append(rawSigs, res.RawSignature)
		certs = append(certs, res.NewCert)

		// The verifier's own key algorithm does not matter.
		_, err = VerifyChain(VerifyChainOptions{
			RawSignatures: rawSigs,
			Certs:         certs,
			AllRawEvents:  raw[:i+1],
			Signer:        signers[0],
		})
		require.NoError(t, err)
	}

	// Pointing an ML-DSA signature at the Ed25519 certificate fails, both in
	// the middle of the chain and at its end.
	for i := 1; i < len(rawSigs); i++ {
		var sig protos.HistorySignature
		require.NoError(t, proto.Unmarshal(rawSigs[i], &sig))
		sig.CertificateIndex = 0
		tampered := append([][]byte{}, rawSigs...)
		tampered[i] = marshalSig(t, &sig)
		_, err := VerifyChain(VerifyChainOptions{
			RawSignatures: tampered,
			Certs:         certs,
			AllRawEvents:  raw,
			Signer:        signers[0],
		})
		require.ErrorContains(t, err, algMismatchErr)
	}

	// With the algorithm field unset (as on signatures written before it
	// existed), the cryptographic check alone rejects the ML-DSA-65 signature
	// pointed at the ML-DSA-87 or the Ed25519 certificate, in the middle of
	// the chain and as its newest signature.
	for _, certIdx := range []uint64{2, 0} {
		for _, n := range []int{len(rawSigs), 2} {
			var sig protos.HistorySignature
			require.NoError(t, proto.Unmarshal(rawSigs[1], &sig))
			sig.Algorithm = protos.SignatureAlgorithm_SIGNATURE_ALGORITHM_UNSPECIFIED
			sig.CertificateIndex = certIdx
			tampered := append([][]byte{}, rawSigs[:n]...)
			tampered[1] = marshalSig(t, &sig)
			_, err := VerifyChain(VerifyChainOptions{
				RawSignatures: tampered,
				Certs:         certs,
				AllRawEvents:  raw[:n],
				Signer:        signers[0],
			})
			require.ErrorContains(t, err, "signature 1: signature verification failed", "cert %d, chain length %d", certIdx, n)
		}
	}
}

func TestMLDSA44NotSupported(t *testing.T) {
	certDER, priv := generateMLDSACert(t, mldsa.MLDSA44(), "/ns/default/app-a")
	s := newTestSigner(t, certDER, priv, parseCert(t, certDER))

	_, err := Sign(s, SignOptions{RawEvents: marshalEvents(t, testEvents())})
	require.ErrorContains(t, err, "unsupported ML-DSA parameter set: ML-DSA-44")

	_, _, err = BuildChildAttestation(s, ChildAttestationInput{
		ParentInstanceId: testParentInstanceID,
		TerminalStatus:   protos.TerminalStatus_TERMINAL_STATUS_COMPLETED,
	})
	require.ErrorContains(t, err, "unsupported ML-DSA parameter set: ML-DSA-44")
}

// Lineage from two apps with different key algorithms, and attestations
// verified by an app whose key algorithm differs from the attester's.
func TestMixedAlgorithmAcrossApps(t *testing.T) {
	certA, privA := generateEd25519CertWithSpiffePath(t, "/ns/default/app-a")
	certB, privB := generateMLDSACert(t, mldsa.MLDSA65(), "/ns/default/app-b")
	signerA := newTestSigner(t, certA, privA, parseCert(t, certA), parseCert(t, certB))
	signerB := newTestSigner(t, certB, privB, parseCert(t, certA), parseCert(t, certB))

	events := testEvents()
	rawA, sigsA, certsA := signChunkWithBinding(t, signerA, events[:2], "wf-a", "A")
	rawB, sigsB, certsB := signChunkWithBinding(t, signerB, events[2:], "wf-b", "B")
	ph := &protos.PropagatedHistory{
		Scope: protos.HistoryPropagationScope_HISTORY_PROPAGATION_SCOPE_LINEAGE,
		Chunks: []*protos.PropagatedHistoryChunk{
			{AppId: "app-a", InstanceId: "wf-a", WorkflowName: "A", RawEvents: rawA, RawSignatures: sigsA, SigningCertChains: certsA},
			{AppId: "app-b", InstanceId: "wf-b", WorkflowName: "B", RawEvents: rawB, RawSignatures: sigsB, SigningCertChains: certsB},
		},
	}
	for _, s := range []*signer.Signer{signerA, signerB} {
		res, err := VerifyPropagatedHistory(VerifyPropagationOptions{History: ph, Signer: s, ExpectedNamespace: "default"})
		require.NoError(t, err)
		assert.Len(t, res.VerifiedCerts, 2)
	}

	for _, pair := range []struct{ attester, verifier *signer.Signer }{
		{signerA, signerB},
		{signerB, signerA},
	} {
		att, chain, err := BuildChildAttestation(pair.attester, ChildAttestationInput{
			ParentInstanceId:      testParentInstanceID,
			ParentTaskScheduledId: testParentTaskID,
			Input:                 wrapperspb.String("in"),
			Output:                wrapperspb.String("out"),
			TerminalStatus:        protos.TerminalStatus_TERMINAL_STATUS_COMPLETED,
		})
		require.NoError(t, err)
		_, err = VerifyChildAttestation(VerifyChildOptions{
			Attestation:                   att,
			SignerCertDER:                 chain,
			EventTimestamp:                testEventTime(),
			ExpectedParentInstanceId:      testParentInstanceID,
			ExpectedParentTaskScheduledId: testParentTaskID,
			ClaimedInput:                  wrapperspb.String("in"),
			ClaimedOutput:                 wrapperspb.String("out"),
			Signer:                        pair.verifier,
		})
		require.NoError(t, err)
	}
}
