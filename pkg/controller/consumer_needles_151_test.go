package controller

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Consumer fleets classify the create-outcome state by substrings of errCreateIncomplete and
// errCreateUnanswerable (#151). A runtime read sees the joined string, but a source-level grep sees
// only the `+`-joined literals, so a needle that straddles a `+` reads as absent while the emitted
// text is unchanged. This test pins each needle inside ONE string literal of its constant.

// constLiterals returns the string literals of the named declaration's expression in worker.go.
func constLiterals(t *testing.T, name string) []string {
	t.Helper()
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "worker.go", nil, 0)
	require.NoError(t, err)

	var lits []string
	found := false
	ast.Inspect(f, func(n ast.Node) bool {
		vs, ok := n.(*ast.ValueSpec)
		if !ok {
			return true
		}
		for i, id := range vs.Names {
			if id.Name != name || i >= len(vs.Values) {
				continue
			}
			found = true
			ast.Inspect(vs.Values[i], func(m ast.Node) bool {
				if bl, ok := m.(*ast.BasicLit); ok && bl.Kind == token.STRING {
					s, err := strconv.Unquote(bl.Value)
					require.NoError(t, err)
					lits = append(lits, s)
				}
				return true
			})
		}
		return true
	})
	require.True(t, found, "declaration of %s not found in worker.go: the test would pass vacuously", name)
	require.NotEmpty(t, lits, "%s has no string literals", name)
	return lits
}

func TestConsumerNeedlesStayInOneLiteral(t *testing.T) {
	cases := []struct {
		name    string
		needle  string
		runtime string
	}{
		{"errCreateIncomplete", "checked again on every resync", errCreateIncomplete},
		{"errCreateIncompleteNoDelete", "checked again on every resync", errCreateIncompleteNoDelete},
		{"errCreateUnanswerable", "and never will", errCreateUnanswerable},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			lits := constLiterals(t, c.name)
			t.Logf("%s: %d string literals", c.name, len(lits))

			inOne := 0
			for _, l := range lits {
				if strings.Contains(l, c.needle) {
					inOne++
				}
			}
			require.GreaterOrEqual(t, inOne, 1,
				"needle %q does not lie entirely inside one string literal of %s (it straddles a `+`, so a source grep reads 0)", c.needle, c.name)
			require.Contains(t, c.runtime, c.needle, "the joined %s must contain needle %q", c.name, c.needle)
		})
	}
}
