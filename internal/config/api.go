package config

import (
	"errors"
	"net"
	"strconv"
	"strings"
	"unicode/utf8"
)

var ErrInvalidAPIConfiguration = errors.New("invalid API configuration")

type API struct {
	DatabaseURL string
	APIKey      string
	PublicAddr  string
	AdminAddr   string
	// MaxPendingTasks rejects new runs while the queue is longer. Zero is unlimited.
	MaxPendingTasks int
}

func APIFromEnvironment(lookup func(string) string) (API, error) {
	maxPending, err := optionalInt(lookup("API_MAX_PENDING_TASKS"), 0)
	if err != nil {
		return API{}, ErrInvalidAPIConfiguration
	}
	config := API{
		DatabaseURL:     strings.TrimSpace(lookup("DATABASE_URL")),
		APIKey:          lookup("API_KEY"),
		PublicAddr:      strings.TrimSpace(lookup("API_LISTEN_ADDR")),
		AdminAddr:       strings.TrimSpace(lookup("ADMIN_LISTEN_ADDR")),
		MaxPendingTasks: maxPending,
	}
	if err := config.Validate(); err != nil {
		return API{}, err
	}
	return config, nil
}

func (c API) Validate() error {
	if c.DatabaseURL == "" || utf8.RuneCountInString(c.APIKey) < 32 || !validListenAddress(c.PublicAddr) || !validListenAddress(c.AdminAddr) || c.PublicAddr == c.AdminAddr || c.MaxPendingTasks < 0 {
		return ErrInvalidAPIConfiguration
	}
	return nil
}

func validListenAddress(address string) bool {
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}
	value, err := strconv.ParseUint(port, 10, 16)
	return err == nil && value > 0
}
