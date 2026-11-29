package webhook

import (
	"bytes"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const secret = "whsec_test_secret"

func TestSignAndVerify(t *testing.T) {
	body := []byte(`{"id":"evt_1","type":"payment.completed"}`)
	now := time.Unix(1_800_000_000, 0)
	header := Sign(secret, now, body)

	if !strings.HasPrefix(header, "t=1800000000,v1=") {
		t.Fatalf("header = %s", header)
	}
	if err := Verify(secret, header, body, DefaultTolerance, now.Add(time.Minute)); err != nil {
		t.Fatalf("Verify: %v", err)
	}
}

func TestVerifyRejections(t *testing.T) {
	body := []byte(`{"amount":150}`)
	now := time.Unix(1_800_000_000, 0)
	good := Sign(secret, now, body)

	cases := []struct {
		name   string
		secret string
		header string
		body   []byte
		at     time.Time
		want   error
	}{
		{"tampered body", secret, good, []byte(`{"amount":15000}`), now, ErrInvalidSignature},
		{"wrong secret", "whsec_other", good, body, now, ErrInvalidSignature},
		{"replayed later", secret, good, body, now.Add(10 * time.Minute), ErrTimestampExpired},
		{"from the future", secret, good, body, now.Add(-10 * time.Minute), ErrTimestampExpired},
		{"missing", secret, "", body, now, ErrMissingSignature},
		{"garbage", secret, "nonsense", body, now, ErrMalformedHeader},
		{"no v1", secret, "t=1800000000", body, now, ErrMalformedHeader},
		{"bad timestamp", secret, "t=abc,v1=00", body, now, ErrMalformedHeader},
		// Changing the timestamp invalidates the signature (it is signed too).
		{"forged timestamp", secret, strings.Replace(good, "t=1800000000", "t=1800000100", 1), body, now, ErrInvalidSignature},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := Verify(tc.secret, tc.header, tc.body, DefaultTolerance, tc.at); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

func TestVerifyAcceptsAnyMatchingV1(t *testing.T) {
	body := []byte(`{}`)
	now := time.Unix(1_800_000_000, 0)
	sig := ComputeSignature(secret, now.Unix(), body)
	header := "t=1800000000,v1=deadbeef,v1=" + sig
	if err := Verify(secret, header, body, DefaultTolerance, now); err != nil {
		t.Fatalf("Verify: %v", err)
	}
}

func TestVerifyRequest(t *testing.T) {
	body := []byte(`{"id":"evt_1"}`)
	r := httptest.NewRequest("POST", "/hooks", bytes.NewReader(body))
	r.Header.Set(HeaderSignature, Sign(secret, time.Now(), body))
	got, err := VerifyRequest(r, secret, 1024)
	if err != nil || !bytes.Equal(got, body) {
		t.Fatalf("VerifyRequest = %q, %v", got, err)
	}

	big := bytes.Repeat([]byte("a"), 2048)
	r = httptest.NewRequest("POST", "/hooks", bytes.NewReader(big))
	r.Header.Set(HeaderSignature, Sign(secret, time.Now(), big))
	if _, err := VerifyRequest(r, secret, 1024); err == nil {
		t.Fatal("oversized body accepted")
	}
}
