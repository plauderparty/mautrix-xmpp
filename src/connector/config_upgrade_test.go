package connector

import (
	"reflect"
	"testing"
	"time"

	"go.mau.fi/util/configupgrade"
	"gopkg.in/yaml.v3"
)

func TestConfigUpgradeCopiesEveryField(t *testing.T) {
	parallelTest(t)
	source := []byte(`
encryption_key_file: /etc/mautrix-xmpp/custom.key
language: de
upload_service: uploads.example.org
allow_http_attachments: true
allow_real_jid: false
auto_receipts: false
pending_timeout: 7s
presence_show: away
presence_status: In a meeting
presence_priority: -5
backfill_count: 12
sync_history: false
sync_recent_users: 33
sync_initial_messages: 44
`)
	var baseNode, sourceNode yaml.Node
	if err := yaml.Unmarshal([]byte(ExampleConfig), &baseNode); err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(source, &sourceNode); err != nil {
		t.Fatal(err)
	}
	helper := configupgrade.NewHelper(&baseNode, &sourceNode)
	upgradeConfig(helper)
	upgraded, err := yaml.Marshal(&baseNode)
	if err != nil {
		t.Fatal(err)
	}
	var got Config
	if err := yaml.Unmarshal(upgraded, &got); err != nil {
		t.Fatal(err)
	}
	disabled := false
	want := Config{
		EncryptionKeyFile: "/etc/mautrix-xmpp/custom.key", Language: "de", UploadService: "uploads.example.org",
		AllowHTTPAttachments: true, AllowRealJID: false, AutoReceipts: false, PendingTimeout: Duration(7 * time.Second),
		PresenceShow: "away", PresenceStatus: "In a meeting", PresencePriority: -5,
		BackfillCount: 12, SyncHistory: &disabled, SyncRecentUsers: 33, SyncInitialMessages: 44,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("upgraded config = %#v, want %#v\nYAML:\n%s", got, want, upgraded)
	}
	if err := got.Validate(); err != nil {
		t.Fatalf("upgraded config did not validate: %v", err)
	}
}
