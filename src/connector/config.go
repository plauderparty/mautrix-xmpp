package connector

import (
	_ "embed"
	"fmt"
	"time"

	"gopkg.in/yaml.v3"
)

//go:embed example-config.yaml
var ExampleConfig string

type Config struct {
	AllowHTTPAttachments bool     `yaml:"allow_http_attachments"`
	AllowRealJID         bool     `yaml:"allow_real_jid"`
	OpenDMs              bool     `yaml:"open_dms"`
	AutoReceipts         bool     `yaml:"auto_receipts"`
	EncryptionKeyFile    string   `yaml:"encryption_key_file"`
	PendingTimeout       Duration `yaml:"pending_timeout"`
	BackfillCount        int      `yaml:"backfill_count"`
	UploadService        string   `yaml:"upload_service"`
}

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
	if c.EncryptionKeyFile == "" {
		return fmt.Errorf("connector.encryption_key_file must point to a base64 32-byte key file")
	}
	if c.PendingTimeout < 0 || c.BackfillCount < 0 {
		return fmt.Errorf("connector timing and backfill values cannot be negative")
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
