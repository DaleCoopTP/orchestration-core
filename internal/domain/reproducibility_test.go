package domain

import (
	"bytes"
	"encoding/hex"
	"errors"
	"testing"
)

func syntheticRoot() SeedRoot {
	return SeedRoot{0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff,
		0x10, 0x21, 0x32, 0x43, 0x54, 0x65, 0x76, 0x87, 0x98, 0xa9, 0xba, 0xcb, 0xdc, 0xed, 0xfe, 0x0f}
}

func TestDeriveItemSeedSyntheticVectors(t *testing.T) {
	t.Parallel()
	root := syntheticRoot()
	tests := []struct {
		name     string
		identity ProfileIdentity
		sample   uint64
		wantHex  string
	}{
		{name: "first", identity: ProfileIdentity{Key: "synthetic-a", Version: "1"}, sample: 0, wantHex: "664ede63749b8f75be6c0e5e31757796aea299f6dee7beb0b71f58964b96671d"},
		{name: "later", identity: ProfileIdentity{Key: "synthetic-a", Version: "1"}, sample: 42, wantHex: "39028d208ce26c8639893755842510cfdad24a0c165dda2013801e73b5bff2b0"},
		{name: "different version", identity: ProfileIdentity{Key: "synthetic-a", Version: "2"}, sample: 42, wantHex: "b0eae9749a66eabec76f8b9ad0aae43e066c5de1ff01971d64f5fd319318cf2c"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			seed, err := DeriveItemSeed(root, test.identity, test.sample)
			if err != nil {
				t.Fatalf("DeriveItemSeed: %v", err)
			}
			if got := hex.EncodeToString(seed[:]); got != test.wantHex {
				t.Errorf("seed = %s", got)
			}
		})
	}
}

func TestZeroBasedSampleIndexGoldenCanonicalBytes(t *testing.T) {
	t.Parallel()
	identity := ProfileIdentity{Key: "synthetic-a", Version: "1"}
	seed, err := DeriveItemSeed(syntheticRoot(), identity, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := hex.EncodeToString(seed[:]); got != "664ede63749b8f75be6c0e5e31757796aea299f6dee7beb0b71f58964b96671d" {
		t.Fatalf("zero index seed = %s", got)
	}
	input, err := CanonicalItemSeedInput(identity, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := hex.EncodeToString(input); got != "6f726368657374726174696f6e2d636f72652f6974656d2d736565642f76310000000b73796e7468657469632d6100000001310000000000000000" {
		t.Fatalf("zero index input = %s", got)
	}
	manifest, err := NewManifest([]ManifestEntry{{SampleIndex: 0, Seed: seed}})
	if err != nil {
		t.Fatal(err)
	}
	digest, err := manifest.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if got := hex.EncodeToString(digest[:]); got != "cd67351d1f726e1c13cbb3919f82a515fdde47137b8fe8796c209f8df4f77c20" {
		t.Fatalf("zero index manifest digest = %s", got)
	}
}

func TestItemSeedsChangeForDistinctInputs(t *testing.T) {
	t.Parallel()
	root := syntheticRoot()
	identity := ProfileIdentity{Key: "synthetic-a", Version: "1"}
	base, err := DeriveItemSeed(root, identity, 7)
	if err != nil {
		t.Fatal(err)
	}
	changedRoot := root
	changedRoot[0]++
	inputs := []struct {
		name string
		root SeedRoot
		id   ProfileIdentity
		idx  uint64
	}{
		{"root", changedRoot, identity, 7},
		{"key", root, ProfileIdentity{Key: "synthetic-b", Version: "1"}, 7},
		{"version", root, ProfileIdentity{Key: "synthetic-a", Version: "2"}, 7},
		{"sample", root, identity, 8},
	}
	for _, input := range inputs {
		t.Run(input.name, func(t *testing.T) {
			got, err := DeriveItemSeed(input.root, input.id, input.idx)
			if err != nil {
				t.Fatal(err)
			}
			if got == base {
				t.Fatal("distinct protocol inputs produced the same synthetic seed")
			}
		})
	}
}

func TestCanonicalItemSeedInputIsUnambiguous(t *testing.T) {
	t.Parallel()
	left, err := CanonicalItemSeedInput(ProfileIdentity{Key: "ab", Version: "c"}, 1)
	if err != nil {
		t.Fatal(err)
	}
	right, err := CanonicalItemSeedInput(ProfileIdentity{Key: "a", Version: "bc"}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(left, right) {
		t.Fatal("length-delimited profile fields produced an ambiguous encoding")
	}
	changedIndex, err := CanonicalItemSeedInput(ProfileIdentity{Key: "ab", Version: "c"}, 2)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(left, changedIndex) {
		t.Fatal("sample index was not canonically encoded")
	}
}

func TestManifestOrderingDigestAndDefensiveCopies(t *testing.T) {
	t.Parallel()
	first := ItemSeed{1}
	second := ItemSeed{2}
	entries := []ManifestEntry{{SampleIndex: 9, Seed: first}, {SampleIndex: 4, Seed: second}}
	manifest, err := NewManifest(entries)
	if err != nil {
		t.Fatal(err)
	}
	entries[0].SampleIndex = 99
	gotEntries := manifest.Entries()
	if gotEntries[0].SampleIndex != 9 {
		t.Fatal("manifest constructor leaked input slice")
	}
	gotEntries[0].SampleIndex = 100
	if manifest.Entries()[0].SampleIndex != 9 {
		t.Fatal("manifest accessor leaked internal slice")
	}

	firstDigest, err := manifest.Digest()
	if err != nil {
		t.Fatal(err)
	}
	secondDigest, err := manifest.Digest()
	if err != nil || firstDigest != secondDigest {
		t.Fatalf("digest must be deterministic: (%x, %x, %v)", firstDigest, secondDigest, err)
	}
	reordered, err := NewManifest([]ManifestEntry{{SampleIndex: 4, Seed: second}, {SampleIndex: 9, Seed: first}})
	if err != nil {
		t.Fatal(err)
	}
	reorderedDigest, err := reordered.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if firstDigest == reorderedDigest {
		t.Fatal("manifest digest ignored entry order")
	}
	if _, err := NewManifest([]ManifestEntry{{SampleIndex: 1}, {SampleIndex: 1}}); !errors.Is(err, ErrInvalidValue) {
		t.Fatalf("duplicate sample indexes error = %v, want invalid value", err)
	}
}

func FuzzCanonicalItemSeedInput(f *testing.F) {
	f.Add("synthetic-key", "1", uint64(0))
	f.Add("a", "bc", uint64(99))
	f.Fuzz(func(t *testing.T, key, version string, sample uint64) {
		identity := ProfileIdentity{Key: ProfileKey(key), Version: ProfileVersion(version)}
		first, err := CanonicalItemSeedInput(identity, sample)
		if err != nil {
			if !errors.Is(err, ErrInvalidValue) {
				t.Fatalf("unexpected error: %v", err)
			}
			return
		}
		second, err := CanonicalItemSeedInput(identity, sample)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(first, second) {
			t.Fatal("canonical encoder was nondeterministic")
		}
	})
}

func FuzzManifestCanonicalInput(f *testing.F) {
	f.Add(uint64(0), uint64(1), byte(1), byte(2))
	f.Fuzz(func(t *testing.T, firstIndex, secondIndex uint64, firstByte, secondByte byte) {
		if firstIndex == secondIndex {
			return
		}
		manifest, err := NewManifest([]ManifestEntry{{SampleIndex: firstIndex, Seed: ItemSeed{firstByte}}, {SampleIndex: secondIndex, Seed: ItemSeed{secondByte}}})
		if err != nil {
			t.Fatal(err)
		}
		first, err := manifest.CanonicalInput()
		if err != nil {
			t.Fatal(err)
		}
		second, err := manifest.CanonicalInput()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(first, second) {
			t.Fatal("manifest canonical encoder was nondeterministic")
		}
	})
}
