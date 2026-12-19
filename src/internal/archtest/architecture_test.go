package archtest

import (
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const modulePrefix = "github.com/mautrix-xmpp/mautrix-xmpp/"

func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found above test directory")
		}
		dir = parent
	}
}

// sourceImports maps each production source directory relative to src/ to its
// imports. Tests may use fakes or the framework, but package boundaries matter.
func sourceImports(t *testing.T) map[string][]string {
	t.Helper()
	src := filepath.Join(repoRoot(t), "src")
	fset := token.NewFileSet()
	out := make(map[string][]string)
	err := filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		file, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, filepath.Dir(path))
		if err != nil {
			return err
		}
		dir := filepath.ToSlash(rel)
		for _, imp := range file.Imports {
			importPath, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				return err
			}
			out[dir] = append(out[dir], importPath)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func isPackageOrChild(target, root string) bool {
	return target == root || strings.HasPrefix(target, root+"/")
}

func localTarget(importPath string) (string, bool) {
	if !strings.HasPrefix(importPath, modulePrefix+"src/") {
		return "", false
	}
	return strings.TrimPrefix(importPath, modulePrefix+"src/"), true
}

func forbiddenImport(dir string, target string) string {
	switch {
	case strings.HasPrefix(dir, "features/"):
		for _, forbidden := range []string{"engine", "connector", "store", "cmd", "xmpp/client", "xmpp/conn"} {
			if isPackageOrChild(target, forbidden) {
				return "feature imports higher layer " + target
			}
		}
		// Feature roots contain portable policy; XML translation belongs in a
		// nested codec package that can depend on xmpp/wire one-way.
		if !strings.Contains(strings.TrimPrefix(dir, "features/"), "/") && isPackageOrChild(target, "xmpp/wire") {
			return "feature domain imports XML adapter " + target
		}
	case dir == "engine":
		for _, forbidden := range []string{"connector", "store", "cmd", "xmpp/client"} {
			if isPackageOrChild(target, forbidden) {
				return "engine imports " + target + "; use consumer-owned interfaces"
			}
		}
	case dir == "store":
		for _, forbidden := range []string{"engine", "connector", "cmd", "xmpp"} {
			if isPackageOrChild(target, forbidden) {
				return "persistence imports " + target + "; implement consumer-owned interfaces"
			}
		}
	case dir == "xmpp/client" || dir == "xmpp/conn":
		for _, forbidden := range []string{"engine", "connector", "store", "cmd"} {
			if isPackageOrChild(target, forbidden) {
				return "transport imports application layer " + target
			}
		}
		if strings.HasPrefix(target, "features/") && target != "features/identity" {
			return "transport imports feature policy " + target
		}
	}
	return ""
}

func TestFrameworkImportsStayInTheAdapter(t *testing.T) {
	for dir, imports := range sourceImports(t) {
		if dir == "connector" || dir == "cmd/mautrix-xmpp" {
			continue
		}
		for _, importPath := range imports {
			if isPackageOrChild(importPath, "maunium.net/go/mautrix") {
				t.Errorf("src/%s imports framework package %s outside the connector adapter", dir, importPath)
			}
		}
	}
}

func TestProtocolLayersDoNotDependOnApplicationLayers(t *testing.T) {
	for dir, imports := range sourceImports(t) {
		for _, importPath := range imports {
			target, ok := localTarget(importPath)
			if !ok {
				continue
			}
			if reason := forbiddenImport(dir, target); reason != "" {
				t.Errorf("src/%s: %s", dir, reason)
			}
		}
	}
}

func TestFeaturesDoNotOwnPersistenceOrSessionTransport(t *testing.T) {
	for dir, imports := range sourceImports(t) {
		if !strings.HasPrefix(dir, "features/") {
			continue
		}
		for _, importPath := range imports {
			if importPath == "database/sql" || isPackageOrChild(importPath, "modernc.org/sqlite") {
				t.Errorf("feature src/%s imports persistence dependency %s", dir, importPath)
			}
			if isPackageOrChild(importPath, "mellium.im/xmpp") && !(dir == "features/identity" && importPath == "mellium.im/xmpp/jid") {
				t.Errorf("feature src/%s imports XMPP session dependency %s; RFC 7622 JID parsing is the sole exception", dir, importPath)
			}
		}
	}
}

func TestFeaturePackagesHaveAgentGuides(t *testing.T) {
	root := repoRoot(t)
	for dir := range sourceImports(t) {
		if !strings.HasPrefix(dir, "features/") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(root, "src", filepath.FromSlash(dir), "AGENTS.md"))
		if err != nil {
			t.Errorf("feature package %s has no AGENTS.md: %v", dir, err)
		} else if len(strings.TrimSpace(string(data))) < 100 {
			t.Errorf("feature package %s AGENTS.md is too short to state its contract", dir)
		}
	}
}

func TestCoreBoundariesHaveAgentGuides(t *testing.T) {
	root := repoRoot(t)
	for _, path := range []string{
		"src/AGENTS.md",
		"src/connector/AGENTS.md",
		"src/engine/AGENTS.md",
		"src/store/AGENTS.md",
		"src/features/AGENTS.md",
		"src/xmpp/AGENTS.md",
		"src/xmpp/conn/AGENTS.md",
		"src/xmpp/client/AGENTS.md",
		"src/xmpp/wire/AGENTS.md",
	} {
		data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(path)))
		if err != nil || len(strings.TrimSpace(string(data))) < 100 {
			t.Errorf("missing or incomplete core guide %s", path)
		}
	}
}

func TestNoLocalFrameworkReplacement(t *testing.T) {
	data, err := os.ReadFile(filepath.Join(repoRoot(t), "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[0] == "replace" {
			t.Fatalf("go.mod contains a replace directive; framework updates would no longer be reproducible: %s", line)
		}
	}
}
