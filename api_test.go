package synccache_test

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// privatePackage names what the public API must never show. A caller could not name these
// types, and a change to them would break callers.
var privatePackage = regexp.MustCompile(`/internal/|memberlist`)

func publicFiles(t *testing.T) []*ast.File {
	t.Helper()
	names, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	var files []*ast.File
	for _, name := range names {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, f)
	}
	return files
}

func privateImports(f *ast.File) map[string]bool {
	names := make(map[string]bool)
	for _, spec := range f.Imports {
		path, _ := strconv.Unquote(spec.Path.Value)
		if privatePackage.MatchString(path) {
			names[path[strings.LastIndex(path, "/")+1:]] = true
		}
	}
	return names
}

// exposed lists every type expression a caller can see: exported signatures, exported fields,
// and exported methods. A value's initializer is not one, so var ErrFull = store.ErrFull is
// fine, because its type is error.
func exposed(decl ast.Decl) []ast.Expr {
	var out []ast.Expr
	fields := func(list *ast.FieldList) {
		if list == nil {
			return
		}
		for _, f := range list.List {
			if len(f.Names) == 0 || slices.ContainsFunc(f.Names, (*ast.Ident).IsExported) {
				out = append(out, f.Type)
			}
		}
	}
	switch d := decl.(type) {
	case *ast.FuncDecl:
		if d.Name.IsExported() {
			out = append(out, d.Type)
		}
	case *ast.GenDecl:
		for _, spec := range d.Specs {
			switch s := spec.(type) {
			case *ast.TypeSpec:
				if !s.Name.IsExported() {
					continue
				}
				switch shape := s.Type.(type) {
				case *ast.StructType:
					fields(shape.Fields)
				case *ast.InterfaceType:
					fields(shape.Methods)
				default:
					out = append(out, s.Type)
				}
			case *ast.ValueSpec:
				if s.Type != nil && slices.ContainsFunc(s.Names, (*ast.Ident).IsExported) {
					out = append(out, s.Type)
				}
			}
		}
	}
	return out
}

func TestThePublicAPINamesNoPrivateType(t *testing.T) {
	seen := 0
	for _, f := range publicFiles(t) {
		private := privateImports(f)
		for _, decl := range f.Decls {
			for _, expr := range exposed(decl) {
				seen++
				ast.Inspect(expr, func(n ast.Node) bool {
					if sel, ok := n.(*ast.SelectorExpr); ok {
						if x, ok := sel.X.(*ast.Ident); ok && private[x.Name] {
							t.Errorf("the public API shows %s.%s", x.Name, sel.Sel.Name)
						}
					}
					return true
				})
			}
		}
	}
	if seen < 20 {
		t.Fatalf("looked at %d types, so this proves nothing", seen)
	}
}

var goBlock = regexp.MustCompile("(?s)```go\n(.*?)```")

var imports = map[string]string{
	"context":   "context",
	"errors":    "errors",
	"fmt":       "fmt",
	"http":      "net/http",
	"log":       "log",
	"signal":    "os/signal",
	"slog":      "log/slog",
	"synccache": "github.com/phroggyy/synccache",
	"syscall":   "syscall",
	"time":      "time",
	"tls":       "crypto/tls",
	"x509":      "crypto/x509",
}

var stubs = map[string]string{
	"Worker":       "type Worker struct{ client *http.Client }\n",
	"ErrThrottled": "var ErrThrottled = errors.New(\"throttled\")\n",
	"parseLimit":   "func parseLimit(http.Header) UpstreamLimit { return UpstreamLimit{} }\n",
	"maxPerSlot":   "func maxPerSlot(a, b Hits) Hits { return a }\n",
	"sharedCert":   "var sharedCert tls.Certificate\n",
	"sharedRoots":  "var sharedRoots *x509.Certificate\n",
}

func importBlock(source string) string {
	var lines []string
	for name, path := range imports {
		if regexp.MustCompile(`\b` + name + `\.`).MatchString(source) {
			lines = append(lines, strconv.Quote(path))
		}
	}
	slices.Sort(lines)
	return "import (\n" + strings.Join(lines, "\n") + "\n)\n\n"
}

func exampleFiles(t *testing.T, block string) (example, rest string) {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), "", "package main\n\n"+block, 0)
	if err != nil {
		t.Fatalf("does not parse: %v\n%s", err, block)
	}
	rest = ""
	for _, id := range f.Unresolved {
		if stub, ok := stubs[id.Name]; ok && !strings.Contains(rest, stub) {
			rest += stub
		}
	}
	if !strings.Contains(block, "func main()") {
		rest += "func main() {}\n"
	}
	return "package main\n\n" + importBlock(block) + block, "package main\n\n" + importBlock(rest) + rest
}

func TestEveryDocumentedExampleCompiles(t *testing.T) {
	goTool, err := exec.LookPath("go")
	if err != nil {
		t.Skip("no go tool here to build with")
	}
	root, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	for _, doc := range []string{"docs/design.md", "README.md"} {
		text, err := os.ReadFile(doc)
		if err != nil {
			t.Fatal(err)
		}
		for i, match := range goBlock.FindAllStringSubmatch(string(text), -1) {
			seen++
			t.Run(doc+"/"+strconv.Itoa(i), func(t *testing.T) {
				example, rest := exampleFiles(t, match[1])
				dir := t.TempDir()
				virtual := filepath.Join(root, "internal", "docexample")
				replace := make(map[string]string)
				for name, source := range map[string]string{"example.go": example, "rest.go": rest} {
					real := filepath.Join(dir, name)
					if err := os.WriteFile(real, []byte(source), 0o644); err != nil {
						t.Fatal(err)
					}
					replace[filepath.Join(virtual, name)] = real
				}
				overlay, err := json.Marshal(map[string]any{"Replace": replace})
				if err != nil {
					t.Fatal(err)
				}
				overlayPath := filepath.Join(dir, "overlay.json")
				if err := os.WriteFile(overlayPath, overlay, 0o644); err != nil {
					t.Fatal(err)
				}
				build := exec.Command(goTool, "build", "-overlay="+overlayPath, "-o="+filepath.Join(dir, "example"), "./internal/docexample")
				build.Dir = root
				if out, err := build.CombinedOutput(); err != nil {
					t.Fatalf("%v\n%s\n%s", err, out, example)
				}
			})
		}
	}
	if seen < 3 {
		t.Fatalf("found %d examples, so this proves nothing", seen)
	}
}
