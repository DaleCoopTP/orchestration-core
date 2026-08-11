package run

import (
	"crypto/sha256"
	"encoding/binary"
	"regexp"

	"github.com/DaleCoopTP/orchestration-core/internal/domain"
)

const commandFingerprintDomain = "orchestration-core/create-command/v1"

var idempotencyKeyPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{8,128}$`)

type Seed struct {
	supplied bool
	root     domain.SeedRoot
}

func SuppliedSeed(value []byte) (Seed, error) {
	if len(value) != len(domain.SeedRoot{}) {
		return Seed{}, typedError(ErrorInvalidCommand)
	}
	var root domain.SeedRoot
	copy(root[:], value)
	return Seed{supplied: true, root: root}, nil
}

func (s Seed) Supplied() bool { return s.supplied }

func (s Seed) Root() (domain.SeedRoot, bool) { return s.root, s.supplied }

type CreateCommand struct {
	IdempotencyKey string
	Profile        domain.ProfileIdentity
	SampleCount    int
	Seed           Seed
}

func (c CreateCommand) Validate() error {
	if !idempotencyKeyPattern.MatchString(c.IdempotencyKey) {
		return typedError(ErrorInvalidCommand)
	}
	if c.SampleCount < 1 || c.SampleCount > 100 {
		return typedError(ErrorInvalidCommand)
	}
	if err := c.Profile.Validate(); err != nil {
		return typedError(ErrorInvalidCommand)
	}
	return nil
}

func Fingerprint(command CreateCommand) ([32]byte, error) {
	if err := command.Validate(); err != nil {
		return [32]byte{}, err
	}
	encoded := make([]byte, 0, len(commandFingerprintDomain)+8+len(command.Profile.Key)+len(command.Profile.Version)+8+1+32)
	encoded = append(encoded, commandFingerprintDomain...)
	encoded = appendCommandValue(encoded, []byte(command.Profile.Key))
	encoded = appendCommandValue(encoded, []byte(command.Profile.Version))
	encoded = binary.BigEndian.AppendUint64(encoded, uint64(command.SampleCount))
	if root, supplied := command.Seed.Root(); supplied {
		encoded = append(encoded, 1)
		encoded = append(encoded, root[:]...)
	} else {
		encoded = append(encoded, 0)
	}
	return sha256.Sum256(encoded), nil
}

func appendCommandValue(destination, value []byte) []byte {
	destination = binary.BigEndian.AppendUint32(destination, uint32(len(value)))
	return append(destination, value...)
}
