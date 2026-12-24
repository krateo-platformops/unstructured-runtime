package controller

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Wherever a pass writes Ready=False/Creating beside Synced=False/ReconcileError, Ready carries the cause too:
// otherwise Ready is blank exactly when somebody looks (#42). Found from the source, because each of these places is
// reached by its own chain of failures and the next one is added by somebody who does not know the others.
func TestCreatingBesideAnErrorCarriesAMessage(t *testing.T) {
	fset := token.NewFileSet()
	pkgs, err := parser.ParseDir(fset, ".", func(f fs.FileInfo) bool { return !strings.HasSuffix(f.Name(), "_test.go") }, 0)
	require.NoError(t, err)
	is := func(e ast.Expr, name string) *ast.CallExpr {
		c, ok := e.(*ast.CallExpr)
		if !ok {
			return nil
		}
		s, ok := c.Fun.(*ast.SelectorExpr)
		if !ok || s.Sel.Name != name {
			return nil
		}
		if x, ok := s.X.(*ast.Ident); !ok || x.Name != "condition" {
			return nil
		}
		return c
	}
	sites := 0
	for _, p := range pkgs {
		for _, f := range p.Files {
			ast.Inspect(f, func(n ast.Node) bool {
				c, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				failed, bare, with := false, false, false
				for _, a := range c.Args {
					failed = failed || is(a, "ReconcileError") != nil
					bare = bare || is(a, "Creating") != nil
					if m := is(a, "WithMessage"); m != nil && len(m.Args) > 0 {
						with = with || is(m.Args[0], "Creating") != nil
					}
				}
				if !failed || !bare && !with {
					return true
				}
				sites++
				if bare {
					t.Errorf("%s: Creating without a message beside ReconcileError", fset.Position(c.Pos()))
				}
				return true
			})
		}
	}
	// A walk that finds nothing passes as well.
	require.GreaterOrEqual(t, sites, 4, "fewer places than there were: does the walk still see them?")
}
