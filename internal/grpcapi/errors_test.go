package grpcapi

import (
	"go/ast"
	"go/parser"
	"go/token"
	"slices"
	"testing"

	"google.golang.org/grpc/codes"
)

// The mapping table is hand written, so a new domain error is easy to forget.
// Both sides are read from source and compared by name.
func TestEveryDomainErrorIsMapped(t *testing.T) {
	declared := declaredErrors(t, "../domain/errors.go")
	if len(declared) == 0 {
		t.Fatal("found no domain errors, the parser is broken")
	}
	mapped := mappedErrors(t, "errors.go")

	for _, name := range declared {
		if !slices.Contains(mapped, name) {
			t.Errorf("domain.%s has no entry in codeByError", name)
		}
	}
	for _, name := range mapped {
		if !slices.Contains(declared, name) {
			t.Errorf("codeByError maps domain.%s, which is not declared in domain/errors.go", name)
		}
	}
}

func TestReasonsAreUniqueAndSetForClientErrors(t *testing.T) {
	seen := make(map[string]bool)
	for _, m := range codeByError {
		if m.code == codes.Internal {
			if m.reason != "" {
				t.Errorf("%v is Internal and must not expose a reason", m.err)
			}
			continue
		}
		if m.reason == "" {
			t.Errorf("%v has no reason", m.err)
		}
		if seen[m.reason] {
			t.Errorf("reason %s is used twice", m.reason)
		}
		seen[m.reason] = true
	}
}

func declaredErrors(t *testing.T, path string) []string {
	t.Helper()

	var names []string
	for _, decl := range parse(t, path).Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.VAR {
			continue
		}
		for _, spec := range gen.Specs {
			value, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for _, name := range value.Names {
				names = append(names, name.Name)
			}
		}
	}
	return names
}

func mappedErrors(t *testing.T, path string) []string {
	t.Helper()

	var names []string
	ast.Inspect(parse(t, path), func(n ast.Node) bool {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		if pkg, ok := sel.X.(*ast.Ident); ok && pkg.Name == "domain" {
			names = append(names, sel.Sel.Name)
		}
		return true
	})
	return names
}

func parse(t *testing.T, path string) *ast.File {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	return file
}
