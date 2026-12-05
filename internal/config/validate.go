package config

import (
	"fmt"
	"net"
	"net/mail"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// The helpers below parse a value and check that it makes sense, so a
// misconfigured binary refuses to start instead of misbehaving later: a zero
// interval is a busy loop or a time.NewTicker panic, a zero batch size a relay
// that never publishes, a broker without a port a client that never connects.

// PositiveInt is Int, and the value must be at least 1.
func PositiveInt(key string, def int) (int, error) {
	n, err := Int(key, def)
	if err != nil {
		return 0, err
	}
	if n < 1 {
		return 0, fmt.Errorf("config: %s=%d must be at least 1", key, n)
	}
	return n, nil
}

// PositiveDuration is Duration, and the value must be greater than 0.
func PositiveDuration(key string, def time.Duration) (time.Duration, error) {
	d, err := Duration(key, def)
	if err != nil {
		return 0, err
	}
	if d <= 0 {
		return 0, fmt.Errorf("config: %s=%s must be greater than 0", key, d)
	}
	return d, nil
}

// PositiveDurations is Durations, with at least one value and every value
// greater than 0.
func PositiveDurations(key string, def []time.Duration) ([]time.Duration, error) {
	ds, err := Durations(key, def)
	if err != nil {
		return nil, err
	}
	if len(ds) == 0 {
		return nil, fmt.Errorf("config: %s needs at least one duration", key)
	}
	for _, d := range ds {
		if d <= 0 {
			return nil, fmt.Errorf("config: %s: %s must be greater than 0", key, d)
		}
	}
	return ds, nil
}

// PostgresURL returns the required key as a postgres:// or postgresql:// URL
// with a host. The value usually holds a password, so errors never echo it.
func PostgresURL(key string) (string, error) {
	v, err := Required(key)
	if err != nil {
		return "", err
	}
	u, err := url.Parse(v)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Host == "" {
		return "", fmt.Errorf("config: %s must be a URL like postgres://user:password@host:5432/db (value not shown: it may hold a password)", key)
	}
	return v, nil
}

// HostPorts returns the required key as a comma-separated list of host:port
// addresses (for example KAFKA_BROKERS).
func HostPorts(key string) ([]string, error) {
	v, err := Required(key)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, a := range strings.Split(v, ",") {
		a = strings.TrimSpace(a)
		if err := checkHostPort(a, true); err != nil {
			return nil, fmt.Errorf("config: %s=%q: %w", key, v, err)
		}
		out = append(out, a)
	}
	return out, nil
}

// HostPort returns key as a host:port address, or def when unset. An empty def
// means "optional": unset returns "".
func HostPort(key, def string) (string, error) {
	v := String(key, def)
	if v == "" {
		return "", nil
	}
	if err := checkHostPort(v, true); err != nil {
		return "", fmt.Errorf("config: %s=%q: %w", key, v, err)
	}
	return v, nil
}

// ListenAddr returns key as an address to listen on, or def when unset. The
// host may be empty (":8080" listens on every interface); the port may not.
func ListenAddr(key, def string) (string, error) {
	v := String(key, def)
	if err := checkHostPort(v, false); err != nil {
		return "", fmt.Errorf("config: %s=%q: %w", key, v, err)
	}
	return v, nil
}

// EmailAddress returns key as an email address, or def when unset.
func EmailAddress(key, def string) (string, error) {
	v := String(key, def)
	if _, err := mail.ParseAddress(v); err != nil {
		return "", fmt.Errorf("config: %s=%q is not an email address", key, v)
	}
	return v, nil
}

func checkHostPort(addr string, needHost bool) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("want host:port")
	}
	if needHost && host == "" {
		return fmt.Errorf("%q has no host", addr)
	}
	if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
		return fmt.Errorf("%q: port must be a number from 1 to 65535", addr)
	}
	return nil
}
