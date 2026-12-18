package connector

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestFrameworkImportsStayInTheAdapter prevents bridgev2 types from leaking
// into the protocol and runtime packages. That boundary is what lets the
// mautrix dependency be updated by changing the module version and the adapter
// rather than rewriting the XMPP engine.
func TestFrameworkImportsStayInTheAdapter(t *testing.T) {
	root := filepath.Join("..")
	fset := token.NewFileSet()
	allowed := map[string]bool{"connector": true, "cmd": true}
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != root && allowed[filepath.Base(path)] {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		for _, imp := range file.Imports {
			importPath := strings.Trim(imp.Path.Value, `"`)
			if strings.HasPrefix(importPath, "maunium.net/go/mautrix") {
				t.Errorf("%s imports framework package %s outside the connector adapter", path, importPath)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestNoLocalFrameworkReplacement(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "go.mod"))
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
