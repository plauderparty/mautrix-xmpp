// Package logsafe keeps sensitive values out of log output. It installs a
// zerolog error marshaler so every .Err(err) call redacts URL credentials,
// query parameters, fragments and key-like assignments before serialization.
package logsafe

import (
	"net/url"
	"regexp"
	"strings"

	"github.com/rs/zerolog"
)

var (
	urlPattern             = regexp.MustCompile(`(?i)\b[a-z][a-z0-9+.-]*://[^\s"'<>]+`)
	authSchemePattern      = regexp.MustCompile(`(?i)\b(Bearer|Basic|Digest)\s+[A-Za-z0-9._~+/=-]+`)
	secretAssignment       = regexp.MustCompile(`(?i)\b([a-z][a-z0-9_.-]{0,40})\s*([=:])\s*("[^"]*"|'[^']*'|[^\s,;)"'}\]]+)`)
	privateKeyBlockPattern = regexp.MustCompile(`(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----`)
)

func init() {
	Install()
}

// Install replaces zerolog's error marshaler with the redacting implementation.
// It is safe to call repeatedly.
func Install() {
	zerolog.ErrorMarshalFunc = func(err error) interface{} {
		if err == nil {
			return nil
		}
		return Redact(err.Error())
	}
}

// Error returns a log-safe error string.
func Error(err error) string {
	if err == nil {
		return ""
	}
	return Redact(err.Error())
}

// Redact removes credentials, keys, tokens and URL secrets from text while
// keeping enough structure for debugging.
func Redact(text string) string {
	if text == "" {
		return text
	}
	text = privateKeyBlockPattern.ReplaceAllString(text, "<private-key>")
	text = urlPattern.ReplaceAllStringFunc(text, redactURL)
	text = authSchemePattern.ReplaceAllStringFunc(text, func(match string) string {
		fields := strings.Fields(match)
		if len(fields) < 2 {
			return match
		}
		placeholder := "<token>"
		if strings.EqualFold(fields[0], "Basic") || strings.EqualFold(fields[0], "Digest") {
			placeholder = "<credentials>"
		}
		return fields[0] + " " + placeholder
	})
	text = secretAssignment.ReplaceAllStringFunc(text, func(match string) string {
		parts := secretAssignment.FindStringSubmatch(match)
		if len(parts) != 4 || !sensitiveName(parts[1]) {
			return match
		}
		value := parts[3]
		if strings.HasPrefix(value, "<") && strings.HasSuffix(value, ">") {
			return match
		}
		quote := ""
		if len(value) >= 2 && ((value[0] == '"' && value[len(value)-1] == '"') || (value[0] == '\'' && value[len(value)-1] == '\'')) {
			quote = string(value[0])
		}
		return parts[1] + parts[2] + quote + placeholder(parts[1]) + quote
	})
	return text
}

func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		if prefix, _, ok := strings.Cut(raw, "://"); ok {
			return prefix + "://<redacted-url>"
		}
		return "<redacted-url>"
	}
	out := u.Scheme + "://" + u.Host
	if u.User != nil || u.Path != "" || u.RawPath != "" || u.RawQuery != "" || u.Fragment != "" {
		out += "/..."
	}
	return out
}

func sensitiveName(name string) bool {
	normalized := strings.ToLower(strings.ReplaceAll(strings.ReplaceAll(name, "-", ""), "_", ""))
	for _, needle := range []string{
		"password", "passwd", "pwd", "secret", "token", "clientkey", "apikey",
		"privatekey", "key", "authorization", "credential", "signature", "sig",
		"session", "cookie", "iv",
	} {
		if strings.Contains(normalized, needle) {
			return true
		}
	}
	return false
}

func placeholder(name string) string {
	normalized := strings.ToLower(strings.ReplaceAll(strings.ReplaceAll(name, "-", ""), "_", ""))
	switch {
	case strings.Contains(normalized, "password"), strings.Contains(normalized, "passwd"), strings.Contains(normalized, "pwd"):
		return "<password>"
	case strings.Contains(normalized, "secret"):
		return "<secret>"
	case strings.Contains(normalized, "token"):
		return "<token>"
	case strings.Contains(normalized, "authorization"), strings.Contains(normalized, "credential"):
		return "<credentials>"
	case strings.Contains(normalized, "signature"), strings.Contains(normalized, "sig"):
		return "<signature>"
	case strings.Contains(normalized, "key"):
		return "<client-key>"
	case strings.Contains(normalized, "session"), strings.Contains(normalized, "cookie"):
		return "<session>"
	case strings.Contains(normalized, "iv"):
		return "<iv>"
	default:
		return "<redacted>"
	}
}
