package connector

import (
	_ "embed"
	"fmt"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
)

//go:embed example-config.yaml
var ExampleConfig string

type Config struct {
	AllowHTTPAttachments bool   `yaml:"allow_http_attachments"`
	AllowRealJID         bool   `yaml:"allow_real_jid"`
	AutoReceipts         bool   `yaml:"auto_receipts"`
	EncryptionKeyFile    string `yaml:"encryption_key_file"`
	// Language is the default language for bridge bot messages. Users can
	// override it for their own Matrix account; empty means English.
	Language       string   `yaml:"language"`
	PendingTimeout Duration `yaml:"pending_timeout"`
	BackfillCount  int      `yaml:"backfill_count"`
	// SyncHistory enables automatic discovery of recent direct conversations
	// and catch-up of messages missed while the bridge was offline. A nil value
	// keeps the feature enabled so older configuration files get the default.
	SyncHistory *bool `yaml:"sync_history"`
	// SyncRecentUsers is the number of recently contacted direct-chat users
	// seeded on an account. Non-positive values use DefaultSyncRecentUsers.
	SyncRecentUsers int `yaml:"sync_recent_users"`
	// SyncInitialMessages bounds the history imported for a newly discovered
	// conversation. Non-positive values use DefaultSyncInitialMessages.
	SyncInitialMessages int    `yaml:"sync_initial_messages"`
	UploadService       string `yaml:"upload_service"`
	// PresenceShow, PresenceStatus and PresencePriority configure the baseline
	// available XMPP presence. Automatic presence mode follows the owner's
	// Matrix presence and maps offline/unavailable to XMPP away; the account
	// stream stays connected. Users can override the mode per Matrix user.
	PresenceShow     string `yaml:"presence_show"`
	PresenceStatus   string `yaml:"presence_status"`
	PresencePriority int    `yaml:"presence_priority"`
}

const (
	DefaultSyncRecentUsers     = 20
	DefaultSyncInitialMessages = 50
)

// Duration parses Go duration strings such as "3s" from YAML.
type Duration time.Duration

func (d *Duration) UnmarshalYAML(node *yaml.Node) error {
	parsed, err := time.ParseDuration(node.Value)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", node.Value, err)
	}
	*d = Duration(parsed)
	return nil
}

func (c *Config) Validate() error {
	if language := strings.TrimSpace(c.Language); language != "" {
		if _, ok := i18n.Default().Match(language); !ok {
			return fmt.Errorf("connector.language %q is not supported (available: en, de)", language)
		}
	}
	if c.EncryptionKeyFile == "" {
		return fmt.Errorf("connector.encryption_key_file must point to a base64 32-byte key file")
	}
	if c.PendingTimeout < 0 || c.BackfillCount < 0 || c.SyncRecentUsers < 0 || c.SyncInitialMessages < 0 {
		return fmt.Errorf("connector timing and backfill values cannot be negative")
	}
	switch strings.ToLower(strings.TrimSpace(c.PresenceShow)) {
	case "", "chat", "away", "xa", "dnd":
	default:
		return fmt.Errorf("connector.presence_show must be empty, chat, away, xa or dnd")
	}
	if len(c.PresenceStatus) > 512 {
		return fmt.Errorf("connector.presence_status exceeds 512 bytes")
	}
	if c.PresencePriority < -128 || c.PresencePriority > 127 {
		return fmt.Errorf("connector.presence_priority must be between -128 and 127")
	}
	return nil
}

// pendingTimeout is how long an initially queued send may remain pending. Once
// it expires the message is reported as not accepted rather than sent later.
func (c *Config) pendingTimeout() time.Duration {
	if c.PendingTimeout <= 0 {
		return 2 * time.Minute
	}
	return time.Duration(c.PendingTimeout)
}

func (c *Config) historySyncEnabled() bool {
	return c.SyncHistory == nil || *c.SyncHistory
}

func (c *Config) syncRecentUsers() int {
	if c.SyncRecentUsers <= 0 {
		return DefaultSyncRecentUsers
	}
	return c.SyncRecentUsers
}

func (c *Config) syncInitialMessages() int {
	if c.SyncInitialMessages <= 0 {
		return DefaultSyncInitialMessages
	}
	return c.SyncInitialMessages
}
