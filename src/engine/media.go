package engine

import (
	"context"
	"fmt"
	"net/http"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/media"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

// PrepareOutboundMedia uploads attachment bytes for an outbound message. For
// direct chats whose peer uses OMEMO, the file is encrypted with XEP-0454
// before it is uploaded so plaintext bytes and the key never reach the HTTP
// upload service. The returned attachment is ready to be persisted in an
// outbox event and used by the OMEMO stanza builder.
func (e *Engine) PrepareOutboundMedia(ctx context.Context, chat messaging.Chat, filename, contentType string, data []byte) (media.Attachment, error) {
	if len(data) == 0 {
		return media.Attachment{}, fmt.Errorf("%w: attachment is empty", media.ErrInvalidFile)
	}
	if int64(len(data)) > media.DefaultMaxFileSize {
		return media.Attachment{}, fmt.Errorf("%w: file is %d bytes, limit is %d", media.ErrInvalidFile, len(data), media.DefaultMaxFileSize)
	}
	filename = media.SafeFilename(filename)
	if filename == "" {
		filename = "attachment"
	}
	if contentType == "" {
		contentType = http.DetectContentType(data)
	}
	encrypted := false
	if store, ok := e.omemoInfra(); ok {
		plan, err := e.resolveOMEMOOutbound(ctx, store, chat)
		if err != nil {
			return media.Attachment{}, err
		}
		encrypted = plan != nil
	}
	if !encrypted {
		url, err := e.UploadFile(ctx, filename, contentType, data)
		if err != nil {
			return media.Attachment{}, err
		}
		att := media.Attachment{
			URL: url, Filename: filename, MIMEType: contentType, Size: int64(len(data)),
		}
		if err := att.Validate(media.DefaultMaxFileSize, e.cfg.AllowHTTP); err != nil {
			return media.Attachment{}, err
		}
		return att, nil
	}
	ciphertext, enc, err := media.EncryptAESGCM(data)
	if err != nil {
		return media.Attachment{}, fmt.Errorf("encrypt attachment: %w", err)
	}
	url, err := e.UploadFile(ctx, filename, contentType, ciphertext)
	if err != nil {
		return media.Attachment{}, err
	}
	if _, err := media.FormatAESGCMURL(url, enc.IV, enc.Key); err != nil {
		return media.Attachment{}, fmt.Errorf("uploaded encrypted attachment URL: %w", err)
	}
	att := media.Attachment{
		URL: url, Filename: filename, MIMEType: contentType, Size: int64(len(data)),
		Encryption: enc,
	}
	if err := att.Validate(media.DefaultMaxFileSize, false); err != nil {
		return media.Attachment{}, err
	}
	return att, nil
}
