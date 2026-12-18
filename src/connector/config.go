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
	SendTimeout          Duration `yaml:"send_timeout"`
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
	if c.SendTimeout < 0 || c.BackfillCount < 0 {
		return fmt.Errorf("connector timing and backfill values cannot be negative")
	}
	return nil
}
