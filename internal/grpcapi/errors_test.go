package grpcapi

import (
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
)

// The mapping table is hand written, so a new domain error is easy to forget.
// This keeps the two in sync by count and names the gap when it appears.
func TestEveryDomainErrorIsMapped(t *testing.T) {
	names := domainErrorNames(t)
	if len(names) == 0 {
		t.Fatal("found no domain errors, the parser is broken")
	}
	if len(codeByError) != len(names) {
		t.Fatalf("domain declares %d errors but codeByError has %d entries; errors: %v",
			len(names), len(codeByError), names)
	}
}

func domainErrorNames(t *testing.T) []string {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), "../domain/errors.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}

	var names []string
	for _, decl := range file.Decls {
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
