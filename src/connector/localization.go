package connector

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
)

const userLanguagePreference = "language"

// userLanguageCache caches a user's stored override. An empty value means the
// database was checked and no override exists.
type languagePreferenceCache struct {
	mu     sync.RWMutex
	values map[id.UserID]string
}

func (c *Connector) localizer() *i18n.Localizer {
	return i18n.Default()
}

func (c *Connector) defaultLanguage() i18n.Language {
	if c != nil && strings.TrimSpace(c.Config.Language) != "" {
		if lang, ok := c.localizer().Match(c.Config.Language); ok {
			return lang
		}
	}
	return c.localizer().DefaultLanguage()
}

// languageForMXID resolves the explicit override for a Matrix user or returns
// an empty string when the configured bridge default should apply. Database
// failures fall back without breaking message delivery.
func (c *Connector) languageForMXID(ctx context.Context, mxid id.UserID) string {
	if c == nil || mxid == "" || c.Store == nil {
		return ""
	}
	cached, ok := func() (string, bool) {
		c.userLanguage.mu.RLock()
		defer c.userLanguage.mu.RUnlock()
		if c.userLanguage.values == nil {
			return "", false
		}
		value, found := c.userLanguage.values[mxid]
		return value, found
	}()
	if ok {
		return cached
	}
	if ctx == nil {
		ctx = context.Background()
	}
	queryCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	value, found, err := c.Store.GetUserPreference(queryCtx, string(mxid), userLanguagePreference)
	if err != nil {
		if c.br != nil {
			c.br.Log.Warn().Err(err).Stringer("user_id", mxid).Msg("Failed to load user language preference")
		}
		return ""
	}
	if !found {
		value = ""
	}
	c.userLanguage.mu.Lock()
	if c.userLanguage.values == nil {
		c.userLanguage.values = make(map[id.UserID]string)
	}
	// A command may have saved a newer preference while the database read was
	// in flight. Never replace that fresh cache entry with the stale result.
	if current, exists := c.userLanguage.values[mxid]; exists {
		c.userLanguage.mu.Unlock()
		return current
	}
	c.userLanguage.values[mxid] = value
	c.userLanguage.mu.Unlock()
	return value
}

func (c *Connector) languageForUser(ctx context.Context, user *bridgev2.User) string {
	if user == nil {
		return ""
	}
	return c.languageForMXID(ctx, user.MXID)
}

// languageForManagementRoom finds the owner's stored preference before the
// framework welcome is sent. This fallback uses the database because the bot
// wrapper only receives the room ID, not the Matrix user object.
func (c *Connector) languageForManagementRoom(ctx context.Context, roomID id.RoomID) string {
	if c == nil || c.br == nil || c.br.DB == nil || roomID == "" {
		return string(c.defaultLanguage())
	}
	users, err := c.br.DB.User.GetAll(ctx)
	if err != nil {
		if c.br != nil {
			c.br.Log.Warn().Err(err).Msg("Failed to list users for management room language")
		}
		return string(c.defaultLanguage())
	}
	for _, user := range users {
		if user != nil && user.ManagementRoom == roomID {
			return c.renderingLanguage(c.languageForMXID(ctx, user.MXID))
		}
	}
	return string(c.defaultLanguage())
}

func (c *Connector) setUserLanguageCache(userID id.UserID, value string) {
	if c == nil || userID == "" {
		return
	}
	c.userLanguage.mu.Lock()
	if c.userLanguage.values == nil {
		c.userLanguage.values = make(map[id.UserID]string)
	}
	c.userLanguage.values[userID] = value
	c.userLanguage.mu.Unlock()
}

func (c *Connector) renderingLanguage(lang string) string {
	if strings.TrimSpace(lang) == "" && c != nil {
		return string(c.defaultLanguage())
	}
	return lang
}

func (c *Connector) effectiveLanguageForUser(ctx context.Context, user *bridgev2.User) string {
	return c.renderingLanguage(c.languageForUser(ctx, user))
}

func (c *Connector) textForLanguage(lang string, key i18n.Key, params i18n.Params) string {
	return c.localizer().Render(c.renderingLanguage(lang), key, params)
}

func (c *Connector) defaultText(key i18n.Key, params i18n.Params) string {
	return c.textForLanguage(string(c.defaultLanguage()), key, params)
}

// text renders Matrix-facing copy for a specific user. Context is used only
// for the preference lookup; presentation timing determines the language.
func (c *Connector) text(ctx context.Context, user *bridgev2.User, key i18n.Key, params i18n.Params) string {
	return c.textForLanguage(c.languageForUser(ctx, user), key, params)
}

func (c *XMPPClient) text(ctx context.Context, key i18n.Key, params i18n.Params) string {
	if c == nil || c.Main == nil {
		return i18n.Default().Render("", key, params)
	}
	var user *bridgev2.User
	if c.UserLogin != nil {
		user = c.UserLogin.User
	}
	return c.Main.text(ctx, user, key, params)
}

func (c *XMPPClient) languageForUser(ctx context.Context) string {
	if c == nil || c.Main == nil || c.UserLogin == nil || c.UserLogin.User == nil {
		return ""
	}
	return c.Main.languageForUser(ctx, c.UserLogin.User)
}

func (c *XMPPClient) effectiveLanguage(ctx context.Context) string {
	if c == nil || c.Main == nil {
		return ""
	}
	return c.Main.renderingLanguage(c.languageForUser(ctx))
}

// localizableError keeps an English fallback for logs and callers that print
// err.Error() directly while allowing Matrix replies to use a catalog key.
type localizableError struct {
	key  i18n.Key
	text string
}

func (e *localizableError) Error() string {
	if e == nil {
		return ""
	}
	return e.text
}

func (e *localizableError) LocalizationKey() i18n.Key {
	if e == nil {
		return ""
	}
	return e.key
}

func newLocalizableError(key i18n.Key, text string) error {
	return &localizableError{key: key, text: text}
}

// errorText translates errors explicitly marked as user-facing. Technical
// errors remain unchanged after any localized prefix supplied by the caller.
func (c *Connector) errorText(ctx context.Context, user *bridgev2.User, err error) string {
	var localizable interface{ LocalizationKey() i18n.Key }
	if errors.As(err, &localizable) {
		return c.text(ctx, user, localizable.LocalizationKey(), nil)
	}
	return err.Error()
}

func (c *XMPPClient) errorText(ctx context.Context, err error) string {
	var user *bridgev2.User
	if c.UserLogin != nil {
		user = c.UserLogin.User
	}
	if c.Main == nil {
		return err.Error()
	}
	return c.Main.errorText(ctx, user, err)
}

func (c *Connector) languageNames(lang string) string {
	l := c.localizer()
	entries := make([]string, 0, len(l.Supported()))
	for _, supported := range l.Supported() {
		entries = append(entries, l.Render(c.renderingLanguage(lang), i18n.KeyLanguageAvailable, i18n.Params{
			"name": i18n.Name(supported),
			"code": string(supported),
		}))
	}
	return strings.Join(entries, ", ")
}

func singleLineParameter(value string) string {
	value = strings.TrimSpace(value)
	value = strings.Map(func(r rune) rune {
		if r == '\n' || r == '\r' || r == '\t' {
			return ' '
		}
		return r
	}, value)
	runes := []rune(value)
	if len(runes) > 64 {
		value = string(runes[:64]) + "…"
	}
	return strings.ReplaceAll(value, "`", "'")
}

func (c *Connector) commandLanguage(ce *commands.Event) {
	if ce == nil || ce.User == nil {
		return
	}
	if len(ce.Args) > 1 {
		ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeyLanguageUsage, nil))
		return
	}
	l := c.localizer()
	defaultLang := c.defaultLanguage()
	if len(ce.Args) == 0 {
		override := c.languageForUser(ce.Ctx, ce.User)
		effective := l.Resolve(c.renderingLanguage(override))
		currentName := i18n.Name(effective)
		languages := c.languageNames(override)
		params := i18n.Params{
			"language":         currentName,
			"code":             string(effective),
			"languages":        languages,
			"default_language": i18n.Name(defaultLang),
			"default_code":     string(defaultLang),
		}
		if _, ok := l.Match(override); ok {
			ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeyLanguageCurrentSet, params))
		} else if strings.TrimSpace(override) != "" {
			params["saved"] = singleLineParameter(override)
			ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeyLanguageCurrentFallback, params))
		} else {
			ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeyLanguageCurrent, params))
		}
		return
	}
	raw := strings.TrimSpace(ce.Args[0])
	if strings.EqualFold(raw, "reset") {
		if c.Store == nil {
			ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeyLanguageSaveFailed, nil))
			return
		}
		ctx, cancel := context.WithTimeout(ce.Ctx, 5*time.Second)
		err := c.Store.DeleteUserPreference(ctx, string(ce.User.MXID), userLanguagePreference)
		cancel()
		if err != nil {
			if c.br != nil {
				c.br.Log.Warn().Err(err).Stringer("user_id", ce.User.MXID).Msg("Failed to reset user language preference")
			}
			ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeyLanguageSaveFailed, nil))
			return
		}
		c.setUserLanguageCache(ce.User.MXID, "")
		effective := defaultLang
		ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeyLanguageReset, i18n.Params{
			"language": i18n.Name(effective),
			"code":     string(effective),
		}))
		return
	}
	matched, ok := l.Match(raw)
	if !ok {
		ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeyLanguageUnsupported, i18n.Params{
			"input":     singleLineParameter(raw),
			"languages": c.languageNames(c.languageForUser(ce.Ctx, ce.User)),
		}))
		return
	}
	if c.Store == nil {
		ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeyLanguageSaveFailed, nil))
		return
	}
	ctx, cancel := context.WithTimeout(ce.Ctx, 5*time.Second)
	err := c.Store.SetUserPreference(ctx, string(ce.User.MXID), userLanguagePreference, string(matched), time.Now().UTC())
	cancel()
	if err != nil {
		if c.br != nil {
			c.br.Log.Warn().Err(err).Stringer("user_id", ce.User.MXID).Str("language", string(matched)).Msg("Failed to save user language preference")
		}
		ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeyLanguageSaveFailed, nil))
		return
	}
	c.setUserLanguageCache(ce.User.MXID, string(matched))
	ce.Reply(c.localizer().Render(string(matched), i18n.KeyLanguageSet, i18n.Params{
		"language":  i18n.Name(matched),
		"code":      string(matched),
		"languages": c.languageNames(string(matched)),
	}))
}
