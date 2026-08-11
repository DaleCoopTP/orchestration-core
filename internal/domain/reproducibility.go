package domain

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
)

const (
	itemSeedDomain = "orchestration-core/item-seed/v1"
	manifestDomain = "orchestration-core/manifest/v1"
)

type SeedRoot [32]byte

type ItemSeed [32]byte

type Digest [32]byte

func CanonicalItemSeedInput(identity ProfileIdentity, sampleIndex uint64) ([]byte, error) {
	if err := identity.Validate(); err != nil {
		return nil, err
	}
	encoded := make([]byte, 0, len(itemSeedDomain)+8+len(identity.Key)+len(identity.Version)+8)
	encoded = append(encoded, itemSeedDomain...)
	encoded = appendLengthPrefixed(encoded, []byte(identity.Key))
	encoded = appendLengthPrefixed(encoded, []byte(identity.Version))
	return binary.BigEndian.AppendUint64(encoded, sampleIndex), nil
}

func DeriveItemSeed(root SeedRoot, identity ProfileIdentity, sampleIndex uint64) (ItemSeed, error) {
	input, err := CanonicalItemSeedInput(identity, sampleIndex)
	if err != nil {
		return ItemSeed{}, err
	}
	mac := hmac.New(sha256.New, root[:])
	_, _ = mac.Write(input)
	var seed ItemSeed
	copy(seed[:], mac.Sum(nil))
	return seed, nil
}

type ManifestEntry struct {
	// SampleIndex is zero-based; use sites constrain it to 0..sample_count-1.
	SampleIndex uint64
	Seed        ItemSeed
}

type Manifest struct {
	entries []ManifestEntry
}

func NewManifest(entries []ManifestEntry) (Manifest, error) {
	if len(entries) == 0 {
		return Manifest{}, invalidValue("manifest entries")
	}
	seen := make(map[uint64]struct{}, len(entries))
	copyEntries := make([]ManifestEntry, len(entries))
	for i, entry := range entries {
		if _, exists := seen[entry.SampleIndex]; exists {
			return Manifest{}, invalidValue("manifest sample index")
		}
		seen[entry.SampleIndex] = struct{}{}
		copyEntries[i] = entry
	}
	return Manifest{entries: copyEntries}, nil
}

func (m Manifest) Entries() []ManifestEntry {
	return append([]ManifestEntry(nil), m.entries...)
}

func (m Manifest) Len() int { return len(m.entries) }

func (m Manifest) CanonicalInput() ([]byte, error) {
	if _, err := NewManifest(m.entries); err != nil {
		return nil, err
	}
	encoded := make([]byte, 0, len(manifestDomain)+8+len(m.entries)*48)
	encoded = append(encoded, manifestDomain...)
	encoded = binary.BigEndian.AppendUint64(encoded, uint64(len(m.entries)))
	for ordinal, entry := range m.entries {
		encoded = binary.BigEndian.AppendUint64(encoded, uint64(ordinal))
		encoded = binary.BigEndian.AppendUint64(encoded, entry.SampleIndex)
		encoded = append(encoded, entry.Seed[:]...)
	}
	return encoded, nil
}

func (m Manifest) Digest() (Digest, error) {
	input, err := m.CanonicalInput()
	if err != nil {
		return Digest{}, err
	}
	return Digest(sha256.Sum256(input)), nil
}

func appendLengthPrefixed(dst, value []byte) []byte {
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(value)))
	return append(dst, value...)
}
