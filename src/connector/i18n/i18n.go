// Package i18n contains the connector's Matrix-facing copy and locale
// selection. It is deliberately independent of bridgev2 so framework updates
// do not require patching the command or login machinery.
package i18n

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"golang.org/x/text/language"
)

// Language is a canonical, lower-case BCP 47 locale tag.
type Language string

const (
	English Language = "en"
	German  Language = "de"
)

// Key identifies one user-facing message in every catalog.
type Key string

// Entry is one catalog message. A plural entry selects One when its Count
// parameter equals one and Other otherwise.
type Entry struct {
	Text  string
	One   string
	Other string
	Count string
}

// Text creates a non-plural catalog entry.
func Text(text string) Entry {
	return Entry{Text: text}
}

// Plural creates an entry with singular and plural templates. Count names the
// integer parameter that selects the form, and both templates may refer to it.
func Plural(count, one, other string) Entry {
	return Entry{One: one, Other: other, Count: count}
}

// Catalog maps message keys to entries for one language.
type Catalog map[Key]Entry

// Params are substituted into message templates.
type Params map[string]any

// Localizer selects catalogs and renders messages with per-key fallback.
type Localizer struct {
	catalogs map[Language]Catalog
	sorted   []Language
	fallback Language
}

var languageNames = map[Language]string{
	English: "English",
	German:  "Deutsch",
}

// New builds a localizer. The fallback should already be supported; if it is
// not, English (or the first deterministically sorted catalog) is used.
func New(catalogs map[Language]Catalog, fallback Language) *Localizer {
	l := &Localizer{catalogs: make(map[Language]Catalog, len(catalogs))}
	for lang, catalog := range catalogs {
		if catalog == nil {
			continue
		}
		l.catalogs[lang] = catalog
		l.sorted = append(l.sorted, lang)
	}
	sort.Slice(l.sorted, func(i, j int) bool { return l.sorted[i] < l.sorted[j] })
	l.fallback = l.matchAvailable(fallback)
	if l.fallback == "" {
		l.fallback = l.matchAvailable(English)
	}
	if l.fallback == "" && len(l.sorted) > 0 {
		l.fallback = l.sorted[0]
	}
	return l
}

var defaultLocalizer = New(map[Language]Catalog{
	English: englishCatalog,
	German:  germanCatalog,
}, English)

// Default returns the application's built-in English and German catalogs.
func Default() *Localizer {
	return defaultLocalizer
}

// ParseTag canonicalizes a user-supplied locale tag and reports whether it is
// a syntactically valid language tag.
func ParseTag(raw string) (Language, bool) {
	raw = strings.ToLower(strings.TrimSpace(strings.ReplaceAll(raw, "_", "-")))
	if raw == "" {
		return "", false
	}
	tag, err := language.Parse(raw)
	if err != nil {
		return "", false
	}
	base, confidence := tag.Base()
	if confidence == language.No || base.String() == "und" {
		return "", false
	}
	canonical := Language(strings.ToLower(tag.String()))
	if canonical == "und" {
		return "", false
	}
	return canonical, true
}

// Base returns the primary language subtag of a locale tag.
func Base(lang Language) Language {
	tag, err := language.Parse(string(lang))
	if err != nil {
		return ""
	}
	base, confidence := tag.Base()
	if confidence == language.No || base.String() == "und" {
		return ""
	}
	return Language(strings.ToLower(base.String()))
}

func (l *Localizer) matchAvailable(raw Language) Language {
	if l == nil || raw == "" {
		return ""
	}
	if normalized, ok := ParseTag(string(raw)); ok {
		if _, exists := l.catalogs[normalized]; exists {
			return normalized
		}
		if base := Base(normalized); base != "" {
			if _, exists := l.catalogs[base]; exists {
				return base
			}
		}
	}
	// Also accept already-normalized internal keys that are not valid external
	// BCP 47 tags (useful for synthetic catalogs in tests).
	if _, exists := l.catalogs[raw]; exists {
		return raw
	}
	return ""
}

// Match finds the supported language for a user-supplied tag, trying the exact
// tag and then its primary language. It returns false for unsupported tags.
func (l *Localizer) Match(raw string) (Language, bool) {
	if l == nil {
		return "", false
	}
	if _, ok := ParseTag(raw); !ok {
		if _, exists := l.catalogs[Language(raw)]; exists {
			return Language(raw), true
		}
		return "", false
	}
	matched := l.matchAvailable(Language(raw))
	return matched, matched != ""
}

// Resolve selects a supported catalog for rendering. Empty input uses the
// configured default. A supported explicit choice wins; an unsupported
// explicit choice falls back to English (or the first available language).
func (l *Localizer) Resolve(raw string) Language {
	if l == nil {
		return ""
	}
	if strings.TrimSpace(raw) == "" {
		if l.fallback != "" {
			return l.fallback
		}
		if len(l.sorted) > 0 {
			return l.sorted[0]
		}
		return ""
	}
	if matched, ok := l.Match(raw); ok {
		return matched
	}
	if matched := l.matchAvailable(English); matched != "" {
		return matched
	}
	if len(l.sorted) > 0 {
		return l.sorted[0]
	}
	return ""
}

// DefaultLanguage is the configured fallback (normally English).
func (l *Localizer) DefaultLanguage() Language {
	if l == nil {
		return ""
	}
	return l.fallback
}

// Supported returns all available languages in deterministic order.
func (l *Localizer) Supported() []Language {
	if l == nil {
		return nil
	}
	return append([]Language(nil), l.sorted...)
}

// Name returns a language's native display name.
func Name(lang Language) string {
	if name, ok := languageNames[lang]; ok {
		return name
	}
	return string(lang)
}

// Has reports whether any catalog contains key.
func (l *Localizer) Has(key Key) bool {
	if l == nil {
		return false
	}
	for _, catalog := range l.catalogs {
		if _, ok := catalog[key]; ok {
			return true
		}
	}
	return false
}

// Render translates key into the requested language. Missing entries or
// incompatible templates fall through to the configured default, then English,
// then any other catalog in sorted order. Rendering never reinterprets values
// as templates.
func (l *Localizer) Render(requested string, key Key, params Params) string {
	if l == nil {
		return string(key)
	}
	target := l.Resolve(requested)
	candidates := make([]Language, 0, len(l.sorted)+2)
	seen := make(map[Language]struct{}, len(l.sorted)+2)
	add := func(lang Language) {
		if lang == "" {
			return
		}
		if _, exists := l.catalogs[lang]; !exists {
			return
		}
		if _, duplicate := seen[lang]; duplicate {
			return
		}
		seen[lang] = struct{}{}
		candidates = append(candidates, lang)
	}
	add(target)
	add(l.fallback)
	add(English)
	for _, lang := range l.sorted {
		add(lang)
	}
	for _, lang := range candidates {
		entry, ok := l.catalogs[lang][key]
		if !ok {
			continue
		}
		if rendered, ok := renderEntry(entry, params); ok {
			return rendered
		}
	}
	return string(key)
}

func renderEntry(entry Entry, params Params) (string, bool) {
	template := entry.Text
	if entry.Count != "" {
		rawCount, ok := params[entry.Count]
		if !ok {
			return "", false
		}
		count, err := parseCount(rawCount)
		if err != nil {
			return "", false
		}
		if count == 1 {
			template = entry.One
		} else {
			template = entry.Other
		}
	}
	return renderTemplate(template, params)
}

func parseCount(value any) (int64, error) {
	switch n := value.(type) {
	case int:
		return int64(n), nil
	case int8:
		return int64(n), nil
	case int16:
		return int64(n), nil
	case int32:
		return int64(n), nil
	case int64:
		return n, nil
	case uint:
		if uint64(n) > uint64(^uint64(0)>>1) {
			return 0, fmt.Errorf("count overflows int64")
		}
		return int64(n), nil
	case uint8:
		return int64(n), nil
	case uint16:
		return int64(n), nil
	case uint32:
		return int64(n), nil
	case uint64:
		if n > uint64(^uint64(0)>>1) {
			return 0, fmt.Errorf("count overflows int64")
		}
		return int64(n), nil
	case string:
		return strconv.ParseInt(strings.TrimSpace(n), 10, 64)
	default:
		return 0, fmt.Errorf("unsupported count type %T", value)
	}
}

func renderTemplate(template string, params Params) (string, bool) {
	if !strings.ContainsRune(template, '{') {
		return template, true
	}
	var out strings.Builder
	out.Grow(len(template))
	for i := 0; i < len(template); {
		open := strings.IndexByte(template[i:], '{')
		if open < 0 {
			out.WriteString(template[i:])
			break
		}
		out.WriteString(template[i : i+open])
		start := i + open + 1
		closeOffset := strings.IndexByte(template[start:], '}')
		if closeOffset <= 0 {
			return "", false
		}
		end := start + closeOffset
		name := template[start:end]
		if !validPlaceholder(name) {
			return "", false
		}
		value, ok := params[name]
		if !ok {
			return "", false
		}
		out.WriteString(fmt.Sprint(value))
		i = end + 1
	}
	return out.String(), true
}

func validPlaceholder(name string) bool {
	if name == "" {
		return false
	}
	for i, r := range name {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' {
			if i == 0 && r >= '0' && r <= '9' {
				return false
			}
			continue
		}
		return false
	}
	return true
}

type entryShape struct {
	plural bool
	text   []string
	one    []string
	other  []string
}

func shapeOf(key Key, entry Entry) (entryShape, string) {
	if entry.Count == "" {
		if entry.One != "" || entry.Other != "" {
			return entryShape{}, fmt.Sprintf("%s: plural templates without a count parameter", key)
		}
		placeholders, ok := collectPlaceholders(entry.Text)
		if !ok {
			return entryShape{}, fmt.Sprintf("%s: invalid placeholder syntax", key)
		}
		return entryShape{text: placeholders}, ""
	}
	if entry.Text != "" || entry.One == "" || entry.Other == "" {
		return entryShape{}, fmt.Sprintf("%s: plural entry must define only one and other", key)
	}
	one, ok := collectPlaceholders(entry.One)
	if !ok {
		return entryShape{}, fmt.Sprintf("%s: invalid singular placeholder syntax", key)
	}
	other, ok := collectPlaceholders(entry.Other)
	if !ok {
		return entryShape{}, fmt.Sprintf("%s: invalid plural placeholder syntax", key)
	}
	if !contains(one, entry.Count) || !contains(other, entry.Count) {
		return entryShape{}, fmt.Sprintf("%s: plural templates must include {%s}", key, entry.Count)
	}
	return entryShape{plural: true, one: one, other: other}, ""
}

func sameShape(a, b entryShape) bool {
	if a.plural != b.plural {
		return false
	}
	if !a.plural {
		return sameStrings(a.text, b.text)
	}
	return sameStrings(a.one, b.one) && sameStrings(a.other, b.other)
}

// Validate verifies placeholder syntax and consistency across a pair of
// catalogs. It is intended for catalog tests and development checks.
func Validate(expected, actual Catalog) []string {
	var issues []string
	expectedShapes := make(map[Key]entryShape, len(expected))
	for key, entry := range expected {
		shape, issue := shapeOf(key, entry)
		if issue != "" {
			issues = append(issues, issue)
		} else {
			expectedShapes[key] = shape
		}
		if _, ok := actual[key]; !ok {
			issues = append(issues, fmt.Sprintf("%s: missing from catalog", key))
		}
	}
	for key, entry := range actual {
		shape, issue := shapeOf(key, entry)
		if issue != "" {
			issues = append(issues, issue)
		}
		reference, ok := expectedShapes[key]
		if !ok {
			if _, exists := expected[key]; !exists {
				issues = append(issues, fmt.Sprintf("%s: unexpected key", key))
			}
			continue
		}
		if issue == "" && !sameShape(reference, shape) {
			issues = append(issues, fmt.Sprintf("%s: placeholders differ", key))
		}
	}
	sort.Strings(issues)
	return issues
}

func collectPlaceholders(template string) ([]string, bool) {
	var out []string
	for i := 0; i < len(template); {
		open := strings.IndexByte(template[i:], '{')
		if open < 0 {
			break
		}
		start := i + open + 1
		closeOffset := strings.IndexByte(template[start:], '}')
		if closeOffset <= 0 {
			return nil, false
		}
		name := template[start : start+closeOffset]
		if !validPlaceholder(name) {
			return nil, false
		}
		if !contains(out, name) {
			out = append(out, name)
		}
		i = start + closeOffset + 1
	}
	sort.Strings(out)
	return out, true
}

func contains(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
