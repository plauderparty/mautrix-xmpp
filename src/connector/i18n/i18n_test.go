package i18n

import (
	"strings"
	"testing"
)

func TestDefaultCatalogParity(t *testing.T) {
	if issues := Validate(englishCatalog, germanCatalog); len(issues) > 0 {
		t.Fatalf("catalog validation failed:\n%s", strings.Join(issues, "\n"))
	}
	if issues := Validate(germanCatalog, englishCatalog); len(issues) > 0 {
		t.Fatalf("reverse catalog validation failed:\n%s", strings.Join(issues, "\n"))
	}
}

func TestLocaleMatchingAndFallback(t *testing.T) {
	localizer := Default()
	for input, want := range map[string]Language{
		"en":      English,
		"EN-us":   English,
		"de":      German,
		"de_DE":   German,
		"de-AT":   German,
		"German":  "",
		"fr":      "",
		"":        "",
		"x-noise": "",
	} {
		got, ok := localizer.Match(input)
		if want == "" {
			if ok {
				t.Errorf("Match(%q) = %q, true; want unsupported", input, got)
			}
			continue
		}
		if !ok || got != want {
			t.Errorf("Match(%q) = %q, %v; want %q, true", input, got, ok, want)
		}
	}
	if got := localizer.Resolve("de-AT"); got != German {
		t.Errorf("Resolve(de-AT) = %q", got)
	}
	if got := localizer.Resolve("fr"); got != English {
		t.Errorf("Resolve(fr) = %q, want English fallback", got)
	}
	if got := localizer.Resolve(""); got != English {
		t.Errorf("Resolve(empty) = %q, want English default", got)
	}
}

func TestFallbackOrderAndMissingKeys(t *testing.T) {
	catalogs := map[Language]Catalog{
		"fr": {"only.fr": Text("bonjour")},
		"de": {"only.de": Text("hallo"), "shared": Text("deutsch")},
		"en": {"shared": Text("english"), "shared2": Text("english2")},
	}
	localizer := New(catalogs, German)
	if got := localizer.Render("de", "shared", nil); got != "deutsch" {
		t.Fatalf("German message = %q", got)
	}
	if got := localizer.Render("de", "shared2", nil); got != "english2" {
		t.Fatalf("per-key English fallback = %q", got)
	}
	// An unsupported explicit language falls back to English, not the default.
	if got := localizer.Render("es", "shared", nil); got != "english" {
		t.Fatalf("explicit unsupported language fallback = %q", got)
	}
	if got := localizer.Render("", "shared", nil); got != "deutsch" {
		t.Fatalf("configured default fallback = %q", got)
	}
	// An unsupported explicit language falls back to English even when the
	// configured default is another language.
	germanDefault := New(map[Language]Catalog{
		English: {"message": Text("english")},
		German:  {"message": Text("deutsch")},
	}, German)
	if got := germanDefault.Resolve("fr"); got != English {
		t.Errorf("explicit unsupported language resolved to %q, want English", got)
	}
	if got := germanDefault.Resolve(""); got != German {
		t.Errorf("empty explicit language resolved to %q, want configured default", got)
	}
	if got := germanDefault.Render("fr", "message", nil); got != "english" {
		t.Errorf("unsupported language rendered %q, want English", got)
	}
	if got := germanDefault.Render("", "message", nil); got != "deutsch" {
		t.Errorf("empty language rendered %q, want configured German default", got)
	}
	// With no English key in the chain, another catalog is used deterministically.
	noEnglish := New(map[Language]Catalog{
		"zz": {"fallback": Text("zz")},
		"fr": {"fallback": Text("fr")},
	}, "de")
	if got := noEnglish.Render("de", "fallback", nil); got != "fr" {
		t.Fatalf("last-resort fallback = %q, want sorted first catalog fr", got)
	}
	// Missing every catalog leaves the key visible rather than silently empty.
	if got := noEnglish.Render("de", "missing", nil); got != "missing" {
		t.Fatalf("missing key = %q", got)
	}
}

func TestTemplateRenderingDoesNotReinterpretParams(t *testing.T) {
	localizer := New(map[Language]Catalog{
		English: {
			"greeting": Text("Hello {name}, fingerprint {fingerprint}"),
			"plural":   Plural("count", "{count} item from {name}", "{count} items from {name}"),
		},
	}, English)
	got := localizer.Render("en", "greeting", Params{"name": "{fingerprint}", "fingerprint": "ABCD"})
	if got != "Hello {fingerprint}, fingerprint ABCD" {
		t.Fatalf("rendered = %q", got)
	}
	for count, want := range map[int]string{
		0: "0 items from Alice",
		1: "1 item from Alice",
		2: "2 items from Alice",
	} {
		if got := localizer.Render("en", "plural", Params{"count": count, "name": "Alice"}); got != want {
			t.Errorf("plural count %d = %q, want %q", count, got, want)
		}
	}
	if got := localizer.Render("en", "plural", Params{"name": "Alice"}); got != "plural" {
		t.Fatalf("missing plural count should not render partial template: %q", got)
	}
	if got := localizer.Render("en", "greeting", Params{"name": "Alice"}); got != "greeting" {
		t.Fatalf("missing placeholder should not render partial template: %q", got)
	}
}

func TestValidateDetectsCatalogDefects(t *testing.T) {
	english := Catalog{
		"ok":      Text("Hello {name}"),
		"plural":  Plural("count", "{count} one", "{count} many"),
		"bad-var": Text("Hello {Name}"),
	}
	german := Catalog{
		"ok":     Text("Hallo {nom}"),
		"plural": Plural("count", "{count} eins", "{count} viele"),
		"extra":  Text("extra"),
	}
	issues := strings.Join(Validate(english, german), "\n")
	for _, want := range []string{"extra: unexpected key", "ok: placeholders differ", "bad-var: invalid placeholder syntax"} {
		if !strings.Contains(issues, want) {
			t.Errorf("validation issues missing %q:\n%s", want, issues)
		}
	}
}

func TestDecisionAnswerWordsExistInBothLanguages(t *testing.T) {
	localizer := Default()
	for _, lang := range []string{"en", "de"} {
		all := strings.ToLower(strings.TrimSpace(localizer.Render(lang, KeyDecisionAnswerAll, nil)))
		no := strings.ToLower(strings.TrimSpace(localizer.Render(lang, KeyDecisionNo, nil)))
		if all == "" || no == "" || all == no {
			t.Errorf("invalid %s answer words: %q / %q", lang, all, no)
		}
	}
}
