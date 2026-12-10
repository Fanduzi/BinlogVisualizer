package remote

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

// DefaultsOptions contains the connection options set in a MySQL option file.
// The Has fields distinguish absent options from explicitly empty values.
type DefaultsOptions struct {
	Host        string
	Port        uint16
	Socket      string
	User        string
	Password    string
	SSLMode     SSLMode
	SSLCA       string
	SSLCert     string
	SSLKey      string
	HasHost     bool
	HasPort     bool
	HasSocket   bool
	HasUser     bool
	HasPassword bool
	HasSSLMode  bool
	HasSSLCA    bool
	HasSSLCert  bool
	HasSSLKey   bool
	hostGroup   int
	socketGroup int
}

// UseSocket reports whether the option file selects a Unix domain socket
// instead of TCP. A non-empty socket wins when host is absent, empty, or
// "localhost", or when socket was set in a higher-precedence group than host.
func (opts DefaultsOptions) UseSocket() bool {
	if !opts.HasSocket || strings.TrimSpace(opts.Socket) == "" {
		return false
	}
	if !opts.HasHost || strings.TrimSpace(opts.Host) == "" {
		return true
	}
	if strings.EqualFold(strings.TrimSpace(opts.Host), "localhost") {
		return true
	}
	return opts.socketGroup > opts.hostGroup
}

type defaultsLine struct {
	number int
	text   string
}

// LoadDefaultsFile reads only the named option file. Read errors wrap an
// *os.PathError. Syntax and validation errors identify the file and line.
func LoadDefaultsFile(path, groupSuffix string) (DefaultsOptions, error) {
	body, err := os.ReadFile(path)
	if err != nil {
		return DefaultsOptions{}, fmt.Errorf("read --defaults-file: %w", err)
	}
	groups := []string{"client", "binlogviz"}
	if groupSuffix != "" {
		suffix := strings.ToLower(groupSuffix)
		groups = append(groups, "client"+suffix, "binlogviz"+suffix)
	}
	var lines [4][]defaultsLine
	group, seenHeader := -1, false
	lineNumber := 0
	for raw := range strings.Lines(string(body)) {
		lineNumber++
		line := strings.TrimSpace(raw)
		switch {
		case defaultsCommentOrEmpty(line):
			continue
		case strings.HasPrefix(strings.ToLower(line), "!include"):
			return DefaultsOptions{}, fmt.Errorf("%s:%d: !include and !includedir directives are not supported", path, lineNumber)
		case line[0] == '[':
			name, rest, closed := strings.Cut(line[1:], "]")
			name = strings.TrimSpace(name)
			if !closed || name == "" || strings.Contains(name, "[") || !defaultsCommentOrEmpty(rest) {
				return DefaultsOptions{}, fmt.Errorf("%s:%d: malformed option group header", path, lineNumber)
			}
			group, seenHeader = slices.Index(groups, strings.ToLower(name)), true
		case !seenHeader:
			return DefaultsOptions{}, fmt.Errorf("%s:%d: option before any group header", path, lineNumber)
		case group >= 0:
			lines[group] = append(lines[group], defaultsLine{lineNumber, line})
		}
	}

	opts := DefaultsOptions{hostGroup: -1, socketGroup: -1}
	for group, entries := range lines {
		for _, entry := range entries {
			if err := opts.setOption(entry.text, group); err != nil {
				return DefaultsOptions{}, fmt.Errorf("%s:%d: %w", path, entry.number, err)
			}
		}
	}
	return opts, nil
}

func (opts *DefaultsOptions) setOption(line string, group int) error {
	strict := group%2 == 1
	key, raw, assigned := strings.Cut(line, "=")
	if comment := strings.IndexAny(key, "#;"); comment >= 0 {
		key, assigned = key[:comment], false
	}
	key = strings.ReplaceAll(strings.ToLower(strings.TrimSpace(key)), "_", "-")
	if key == "" {
		return errors.New("empty option name")
	}
	var target *string
	var present *bool
	switch key {
	case "host":
		target, present = &opts.Host, &opts.HasHost
	case "socket":
		target, present = &opts.Socket, &opts.HasSocket
	case "user":
		target, present = &opts.User, &opts.HasUser
	case "password":
		target, present = &opts.Password, &opts.HasPassword
	case "ssl-ca":
		target, present = &opts.SSLCA, &opts.HasSSLCA
	case "ssl-cert":
		target, present = &opts.SSLCert, &opts.HasSSLCert
	case "ssl-key":
		target, present = &opts.SSLKey, &opts.HasSSLKey
	case "port", "ssl-mode":
	default:
		if strict {
			if strings.ContainsFunc(key, func(r rune) bool { return r != '-' && !unicode.IsLetter(r) && !unicode.IsDigit(r) }) {
				return errors.New("malformed option name")
			}
			return fmt.Errorf("unknown option %q", key)
		}
		return nil
	}
	if !assigned {
		return fmt.Errorf("option %q requires a value after '='", key)
	}
	value, err := parseDefaultsValue(strings.TrimSpace(raw))
	if err != nil {
		return fmt.Errorf("option %q: %w", key, err)
	}
	if target != nil {
		*target, *present = value, true
		switch key {
		case "host":
			opts.hostGroup = group
		case "socket":
			opts.socketGroup = group
		}
		return nil
	}
	if key == "port" {
		port, err := strconv.ParseUint(value, 10, 16)
		if err != nil || port == 0 {
			return errors.New("invalid port: expected an integer from 1 to 65535")
		}
		opts.Port, opts.HasPort = uint16(port), true
		return nil
	}
	mode, err := ParseSSLMode(strings.ToLower(value))
	if err != nil {
		return errors.New("invalid ssl-mode: expected disabled, preferred, required, verify_ca, or verify_identity")
	}
	opts.SSLMode, opts.HasSSLMode = mode, true
	return nil
}

func defaultsCommentOrEmpty(text string) bool {
	text = strings.TrimSpace(text)
	return text == "" || text[0] == '#' || text[0] == ';'
}

var defaultsEscapes = strings.NewReplacer(
	`\\`, `\`, `\'`, `'`, `\"`, `"`,
	`\b`, "\b", `\t`, "\t", `\n`, "\n", `\r`, "\r", `\s`, " ",
)

// Errors from value parsing omit the value because it may be a password.
func parseDefaultsValue(value string) (string, error) {
	if value == "" || (value[0] != '\'' && value[0] != '"') {
		if comment := strings.IndexAny(value, "#;"); comment >= 0 {
			value = strings.TrimSpace(value[:comment])
		}
		return defaultsEscapes.Replace(value), nil
	}
	quote := value[0]
	for i := 1; i < len(value); i++ {
		switch value[i] {
		case '\\':
			i++
		case quote:
			if !defaultsCommentOrEmpty(value[i+1:]) {
				return "", errors.New("unexpected text after closing quote")
			}
			return defaultsEscapes.Replace(value[1:i]), nil
		}
	}
	return "", errors.New("unclosed quoted value")
}
