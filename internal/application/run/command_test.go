package run

import (
	"encoding/hex"
	"errors"
	"testing"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
)

func TestSuppliedSeedRequiresExactly32Bytes(t *testing.T) {
	for _, size := range []int{0, 1, 31, 33, 64} {
		_, err := SuppliedSeed(make([]byte, size))
		if !errors.Is(err, ErrInvalidCommand) {
			t.Fatalf("SuppliedSeed(%d bytes) error = %v, want invalid command", size, err)
		}
	}
	seed, err := SuppliedSeed(make([]byte, 32))
	if err != nil || !seed.Supplied() {
		t.Fatalf("SuppliedSeed(32 bytes) = (%v, %v)", seed, err)
	}
}

func TestFingerprintCanonicalContract(t *testing.T) {
	command := CreateCommand{
		IdempotencyKey: "request-key-1",
		Profile:        domain.ProfileIdentity{Key: "synthetic-echo", Version: "1"},
		SampleCount:    2,
	}
	fingerprint, err := Fingerprint(command)
	if err != nil {
		t.Fatalf("Fingerprint() error = %v", err)
	}
	const want = "e006a2fe0366aadcfb468d7d803b3f24042f8bac6e0360705f3c02d5d557cffc"
	if got := hex.EncodeToString(fingerprint[:]); got != want {
		t.Fatalf("Fingerprint() = %s, want %s", got, want)
	}

	changedKey := command
	changedKey.IdempotencyKey = "request-key-2"
	if got, _ := Fingerprint(changedKey); got != fingerprint {
		t.Fatal("idempotency key changed the command fingerprint")
	}
	seed, err := SuppliedSeed(make([]byte, 32))
	if err != nil {
		t.Fatalf("SuppliedSeed() error = %v", err)
	}
	withSeed := command
	withSeed.Seed = seed
	withSeedFingerprint, err := Fingerprint(withSeed)
	if err != nil {
		t.Fatalf("Fingerprint(with seed) error = %v", err)
	}
	const wantSupplied = "92654ef8608fd938477df1445d93f79012b8d0c0b9b2f2eae9997e702d32b01f"
	if got := hex.EncodeToString(withSeedFingerprint[:]); got != wantSupplied {
		t.Fatalf("Fingerprint(with seed) = %s, want %s", got, wantSupplied)
	}
	if withSeedFingerprint == fingerprint {
		t.Fatal("omitted and explicitly supplied zero seed have equal fingerprints")
	}
	differentSeed, err := SuppliedSeed(bytesOf(32, 1))
	if err != nil {
		t.Fatalf("SuppliedSeed(different) error = %v", err)
	}
	withDifferentSeed := command
	withDifferentSeed.Seed = differentSeed
	if got, _ := Fingerprint(withDifferentSeed); got == withSeedFingerprint {
		t.Fatal("different supplied seed bytes have equal fingerprints")
	}
	changedCount := command
	changedCount.SampleCount++
	if got, _ := Fingerprint(changedCount); got == fingerprint {
		t.Fatal("sample count did not affect fingerprint")
	}
}

func TestIdempotencyKeyBoundaries(t *testing.T) {
	valid := CreateCommand{Profile: domain.ProfileIdentity{Key: "profile", Version: "1"}, SampleCount: 1}
	for _, key := range []string{"12345678", string(bytesOf(128, 'a')), "A0._:-valid"} {
		command := valid
		command.IdempotencyKey = key
		if err := command.Validate(); err != nil {
			t.Fatalf("Validate(%d-byte key) error = %v", len(key), err)
		}
	}
	for _, key := range []string{"1234567", string(bytesOf(129, 'a')), "1234567é", "newline1\n"} {
		command := valid
		command.IdempotencyKey = key
		if !errors.Is(command.Validate(), ErrInvalidCommand) {
			t.Fatalf("Validate(%q) accepted invalid key", key)
		}
	}
}

func bytesOf(size int, value byte) []byte {
	result := make([]byte, size)
	for index := range result {
		result[index] = value
	}
	return result
}
