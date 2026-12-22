package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/media"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

var ErrUploadUnavailable = errors.New("XMPP HTTP upload is unavailable")

// UploadFile uploads bytes through XEP-0363 and returns the public download
// URL. The upload service is discovered once per connection and cached.
func (e *Engine) UploadFile(ctx context.Context, filename, contentType string, data []byte) (string, error) {
	if len(data) == 0 {
		return "", errors.New("cannot upload an empty file")
	}
	filename = media.SafeFilename(filename)
	if filename == "" {
		filename = "upload.bin"
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	service, maxSize, err := e.uploadServiceInfo(ctx)
	if err != nil {
		return "", err
	}
	if int64(len(data)) > maxSize {
		return "", fmt.Errorf("%w: file is %d bytes, server allows %d", media.ErrFetchTooLarge, len(data), maxSize)
	}
	resp, err := e.RequestIQ(ctx, xmppwire.BuildUploadSlot(service, randomID("iq-"), filename, contentType, int64(len(data))))
	if err != nil {
		return "", fmt.Errorf("request upload slot: %w", err)
	}
	slot := resp.Child(xmppwire.NSHTTPUpload, "slot")
	if slot == nil {
		return "", fmt.Errorf("%w: server returned no upload slot", ErrUploadUnavailable)
	}
	put := slot.Child(xmppwire.NSHTTPUpload, "put")
	get := slot.Child(xmppwire.NSHTTPUpload, "get")
	if put == nil || get == nil {
		return "", fmt.Errorf("%w: incomplete upload slot", ErrUploadUnavailable)
	}
	putURL, err := validateUploadURL(put.Attr("url"), e.cfg.AllowHTTP)
	if err != nil {
		return "", fmt.Errorf("upload slot PUT URL: %w", err)
	}
	getURL, err := validateUploadURL(get.Attr("url"), e.cfg.AllowHTTP)
	if err != nil {
		return "", fmt.Errorf("upload slot GET URL: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, putURL.String(), bytes.NewReader(data))
	if err != nil {
		return "", fmt.Errorf("build upload request: %w", err)
	}
	req.ContentLength = int64(len(data))
	req.Header.Set("Content-Type", contentType)
	slotContentType := false
	var headerBytes int
	for _, header := range put.ChildrenNamed(xmppwire.NSHTTPUpload, "header") {
		name := strings.TrimSpace(header.Attr("name"))
		if !validUploadHeader(name, header.Text) || reservedUploadHeader(name) {
			continue
		}
		headerBytes += len(name) + len(header.Text)
		if headerBytes > 64<<10 {
			return "", errors.New("upload slot headers exceed safety limit")
		}
		// XEP-0363 requires the client to include every header supplied in
		// the slot, including arbitrary authorization headers chosen by the
		// upload component. Only request-framing headers are excluded so a
		// slot cannot alter the target, body length or connection semantics.
		// Preserve repeated headers via Add instead of overwriting.
		if strings.EqualFold(name, "Content-Type") && !slotContentType {
			req.Header.Del("Content-Type")
			slotContentType = true
		}
		req.Header.Add(name, header.Text)
	}
	client := media.NewHTTPClient(media.FetchPolicy{
		AllowHTTP: e.cfg.AllowHTTP, AllowPrivate: e.cfg.AllowPrivateHTTP, Timeout: 60 * time.Second,
	})
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	httpResp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("upload file to XMPP server: %w", media.RedactError(err))
	}
	defer httpResp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(httpResp.Body, 4096))
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		return "", fmt.Errorf("upload file to XMPP server: HTTP status %d", httpResp.StatusCode)
	}
	return getURL.String(), nil
}

func validateUploadURL(raw string, allowHTTP bool) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return nil, errors.New("malformed URL")
	}
	if u.Scheme != "https" && !(allowHTTP && u.Scheme == "http") {
		return nil, fmt.Errorf("scheme %q is not allowed", u.Scheme)
	}
	return u, nil
}

func validUploadHeader(name, value string) bool {
	if name == "" || value == "" || strings.ContainsAny(value, "\r\n\x00") {
		return false
	}
	for _, r := range name {
		if r > 127 || r <= 32 || strings.ContainsRune("()<>@,;:\\\"/[]?={}", r) {
			return false
		}
	}
	return true
}

func reservedUploadHeader(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "host", "content-length", "transfer-encoding", "connection",
		"keep-alive", "proxy-connection", "proxy-authenticate",
		"proxy-authorization", "te", "trailer", "upgrade":
		return true
	default:
		return false
	}
}

func (e *Engine) uploadServiceInfo(ctx context.Context) (string, int64, error) {
	e.uploadMu.Lock()
	defer e.uploadMu.Unlock()
	if e.uploadChecked {
		if e.uploadService == "" {
			return "", 0, ErrUploadUnavailable
		}
		return e.uploadService, e.uploadMax, nil
	}
	if e.cfg.UploadService != "" {
		service, err := identity.ParseJID(e.cfg.UploadService)
		if err != nil || !service.IsBare() {
			return "", 0, fmt.Errorf("%w: invalid configured upload service", ErrUploadUnavailable)
		}
		e.uploadService, e.uploadMax, e.uploadChecked = service.String(), media.DefaultMaxFileSize, true
		return e.uploadService, e.uploadMax, nil
	}
	service, maxSize, err := e.discoverUploadService(ctx)
	if err != nil {
		// Do not permanently cache a transient failure.
		return "", 0, err
	}
	e.uploadService, e.uploadMax, e.uploadChecked = service, maxSize, true
	return service, maxSize, nil
}

func dataFormField(info *xmppwire.Element, variable string) *xmppwire.DataField {
	if info == nil {
		return nil
	}
	for _, x := range info.ChildrenNamed(xmppwire.NSDataForm, "x") {
		form := xmppwire.ParseDataForm(x)
		if form == nil {
			continue
		}
		if field := form.Field(variable); field != nil {
			return field
		}
	}
	return nil
}

func (e *Engine) discoverUploadService(ctx context.Context) (string, int64, error) {
	itemsResp, err := e.RequestIQ(ctx, xmppwire.BuildDiscoItems(e.cfg.Account.Domain, randomID("iq-")))
	if err != nil {
		return "", 0, fmt.Errorf("%w: disco#items: %v", ErrUploadUnavailable, err)
	}
	items := itemsResp.Child(xmppwire.NSDiscoItems, "query")
	if items == nil {
		return "", 0, fmt.Errorf("%w: no disco#items result", ErrUploadUnavailable)
	}
	children := items.ChildrenNamed(xmppwire.NSDiscoItems, "item")
	if len(children) > 20 {
		children = children[:20]
	}
	for _, item := range children {
		jid := item.Attr("jid")
		if jid == "" {
			continue
		}
		infoResp, err := e.RequestIQ(ctx, xmppwire.BuildDiscoInfo(jid, randomID("iq-")))
		if err != nil {
			continue
		}
		info := infoResp.Child(xmppwire.NSDiscoInfo, "query")
		if info == nil {
			continue
		}
		found := false
		for _, feature := range info.ChildrenNamed(xmppwire.NSDiscoInfo, "feature") {
			if feature.Attr("var") == xmppwire.NSHTTPUpload {
				found = true
				break
			}
		}
		if !found {
			continue
		}
		formType, maxField := dataFormField(info, "FORM_TYPE"), dataFormField(info, "max-file-size")
		if formType == nil || len(formType.Values) == 0 || formType.Values[0] != xmppwire.NSHTTPUpload {
			continue
		}
		maxSize := int64(media.DefaultMaxFileSize)
		if maxField != nil && len(maxField.Values) > 0 {
			if parsed, err := strconv.ParseInt(strings.TrimSpace(maxField.Values[0]), 10, 64); err == nil && parsed > 0 {
				maxSize = parsed
			}
		}
		return jid, maxSize, nil
	}
	return "", 0, fmt.Errorf("%w: no component advertises %s", ErrUploadUnavailable, xmppwire.NSHTTPUpload)
}
