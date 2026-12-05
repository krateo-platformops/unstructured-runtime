package condition

import (
	"bytes"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"encoding/json"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// docs/ready-reasons.json is this runtime's machine-readable WRITER table for the cross-repo
// registry of Krateo condition reasons (plumbing assembles the writers' tables and fails when two
// writers give one reason different classes). These tests keep it equal to what this package emits.
//
// The emission set is not scanned from source text: every constructor is CALLED and the
// Type/Status/Reason it returns is what the table is compared with. What is asserted about the
// SOURCE is only which exported functions exist (parsed declarations, not mentions), so that a new
// constructor cannot be added without a row in constructorTable below.

const readyReasonsPath = "../../../../docs/ready-reasons.json"

type reasonRow struct {
	Type     string `json:"type"`
	Reason   string `json:"reason"`
	Status   string `json:"status"`
	Writer   string `json:"writer"`
	ClearsBy string `json:"clearsBy,omitempty"`
	Since    string `json:"since"`
	Meaning  string `json:"meaning"`
	Why      string `json:"why,omitempty"`
}

type key struct{ typ, status, reason string }

func (k key) String() string { return k.typ + "/" + k.status + "/" + k.reason }

// constructorTable lists every exported function in this package that returns a metav1.Condition,
// by name, with a call that yields one condition. TestConstructorTableIsExhaustive fails when the
// package declares one that is missing here (or this lists one that no longer exists).
var constructorTable = map[string]func() metav1.Condition{
	"Unavailable":                  Unavailable,
	"Creating":                     Creating,
	"ReadyPaused":                  ReadyPaused,
	"ObserveFailed":                func() metav1.Condition { return ObserveFailed("m") },
	"CreateOutcomeUnknown":         func() metav1.Condition { return CreateOutcomeUnknown("m") },
	"CreateOutcomeUnanswerable":    func() metav1.Condition { return CreateOutcomeUnanswerable("m") },
	"CreateOutcomeUnresolved":      func() metav1.Condition { return CreateOutcomeUnresolved("m") },
	"DeletionWaitsOnCreateOutcome": func() metav1.Condition { return DeletionWaitsOnCreateOutcome("m") },
	"Deleting":                     Deleting,
	"Available":                    Available,
	"ZeroEvidence":                 ZeroEvidence,
	"ReconcileSuccess":             ReconcileSuccess,
	"ReconcileError":               func() metav1.Condition { return ReconcileError(errors.New("e")) },
	"ManagementPolicyInvalid":      func() metav1.Condition { return ManagementPolicyInvalid("m") },
	"DeletionPolicyInvalid":        func() metav1.Condition { return DeletionPolicyInvalid("m") },
	"CreateNotDeclared":            func() metav1.Condition { return CreateNotDeclared("m") },
	"UpdateNotDeclared":            func() metav1.Condition { return UpdateNotDeclared("m") },
	"ReconcileDeferred":            func() metav1.Condition { return ReconcileDeferred("k", time.Time{}) },
	"ReconcilePaused":              ReconcilePaused,
	"CreateWithheld":               func() metav1.Condition { return CreateWithheld("m") },
}

// notEnumerable are exported functions returning a metav1.Condition that do not emit one fixed
// reason: FailWithReason takes the reason from its caller, WithMessage returns its argument.
var notEnumerable = map[string]bool{"FailWithReason": true, "WithMessage": true}

func loadRows(t *testing.T) []reasonRow {
	t.Helper()
	raw, err := os.ReadFile(readyReasonsPath)
	if err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var rows []reasonRow
	if err := dec.Decode(&rows); err != nil {
		t.Fatalf("docs/ready-reasons.json: %v", err)
	}
	return rows
}

// checkRows is the whole rule set, so the mutant tests below can feed it altered tables.
func checkRows(rows []reasonRow) []string {
	var errs []string
	emitted := map[key]bool{}
	for _, f := range constructorTable {
		c := f()
		emitted[key{c.Type, string(c.Status), c.Reason}] = true
	}
	seen := map[key]bool{}
	for _, r := range rows {
		k := key{r.Type, r.Status, r.Reason}
		if seen[k] {
			errs = append(errs, "duplicate row "+k.String())
		}
		seen[k] = true
		if !emitted[k] {
			msg := "row " + k.String() + " is not emitted by any constructor in this package"
			for e := range emitted {
				if e.reason == r.Reason {
					msg += " (a constructor emits reason " + r.Reason + " as " + e.String() + ": type and status must equal the constructor's return value)"
				}
			}
			errs = append(errs, msg)
		}
		if r.Writer != "unstructured-runtime" {
			errs = append(errs, "row "+k.String()+": writer is "+r.Writer+", want unstructured-runtime")
		}
		if r.Since == "" || r.Meaning == "" {
			errs = append(errs, "row "+k.String()+": since and meaning are required")
		}
		readyNotTrue := r.Type == "Ready" && r.Status != "True"
		switch {
		case readyNotTrue && r.ClearsBy == "":
			errs = append(errs, "row "+k.String()+": Ready not-True needs clearsBy")
		case !readyNotTrue && r.Type == "Ready" && r.ClearsBy != "":
			errs = append(errs, "row "+k.String()+": Ready=True must not carry clearsBy")
		}
		if r.ClearsBy != "" {
			switch r.ClearsBy {
			case "controller", "outside", "spec", "deliberate":
			default:
				errs = append(errs, "row "+k.String()+": clearsBy "+r.ClearsBy+" is not in the enum")
			}
		}
		if readyNotTrue && strings.TrimSpace(r.Why) == "" {
			errs = append(errs, "row "+k.String()+": Ready not-True needs a why justifying clearsBy")
		}
		if r.Type != "Ready" && r.Type != "Synced" {
			errs = append(errs, "row "+k.String()+": unknown type")
		}
	}
	for k := range emitted {
		if !seen[k] {
			errs = append(errs, "constructor emits "+k.String()+" but docs/ready-reasons.json has no row for it")
		}
	}
	sort.Strings(errs)
	return errs
}

func TestReadyReasonsTableMatchesConstructors(t *testing.T) {
	if errs := checkRows(loadRows(t)); len(errs) > 0 {
		t.Fatalf("docs/ready-reasons.json is out of step with pkg/tools/unstructured/condition:\n  %s", strings.Join(errs, "\n  "))
	}
}

const fieldsDocPath = "../../../../docs/ready-reasons.md"

var rowFields = []string{"type", "reason", "status", "writer", "clearsBy", "since", "meaning", "why"}

// provenance reads the two field lists from the header note next to the table. Missing header, a
// field the rows do not have, or a row field left unclassified is an error.
func provenance(note string, rows []string) []string {
	var errs []string
	lists := map[string][]string{}
	for _, line := range strings.Split(note, "\n") {
		for _, tag := range []string{"Derived and test-checked:", "Hand-asserted and checked only cross-repo"} {
			if strings.HasPrefix(strings.TrimPrefix(line, "- "), tag) {
				names := line
				if i := strings.Index(names, "("); i >= 0 {
					names = names[:i] // the parenthesis is prose
				}
				for i, seg := range strings.Split(names, "`") {
					if i%2 == 1 {
						lists[tag] = append(lists[tag], seg)
					}
				}
			}
		}
	}
	have := map[string]bool{}
	for _, f := range rows {
		have[f] = true
	}
	classified := map[string]bool{}
	for _, tag := range []string{"Derived and test-checked:", "Hand-asserted and checked only cross-repo"} {
		if len(lists[tag]) == 0 {
			errs = append(errs, "header note lacks the list starting "+tag)
		}
		for _, f := range lists[tag] {
			if !have[f] {
				errs = append(errs, "header lists field "+f+" which the rows do not have")
			}
			classified[f] = true
		}
	}
	for f := range have {
		if !classified[f] {
			errs = append(errs, "row field "+f+" is in neither provenance list")
		}
	}
	sort.Strings(errs)
	return errs
}

func TestReadyReasonsFieldProvenanceHeader(t *testing.T) {
	raw, err := os.ReadFile(fieldsDocPath)
	if err != nil {
		t.Fatal(err)
	}
	if errs := provenance(string(raw), rowFields); len(errs) > 0 {
		t.Fatalf("docs/ready-reasons.md: %s", strings.Join(errs, "; "))
	}
	// the field list the header is checked against must be the struct the JSON is decoded into
	var want []string
	rt := reflect.TypeOf(reasonRow{})
	for i := 0; i < rt.NumField(); i++ {
		want = append(want, strings.Split(rt.Field(i).Tag.Get("json"), ",")[0])
	}
	if strings.Join(want, ",") != strings.Join(rowFields, ",") {
		t.Fatalf("rowFields %v out of step with reasonRow %v", rowFields, want)
	}
	for name, mutant := range map[string]string{
		"header missing":     "",
		"bogus field listed": string(raw) + "\n- Derived and test-checked: `type`, `bogus`\n",
		"field unclassified": strings.Replace(string(raw), "`clearsBy`, ", "", 1),
	} {
		if len(provenance(mutant, rowFields)) == 0 {
			t.Errorf("mutant %q was not caught", name)
		}
	}
}

func TestConstructorTableIsExhaustive(t *testing.T) {
	fset := token.NewFileSet()
	pkgs, err := parser.ParseDir(fset, ".", func(fi os.FileInfo) bool { return !strings.HasSuffix(fi.Name(), "_test.go") }, 0)
	if err != nil {
		t.Fatal(err)
	}
	declared := map[string]bool{}
	for _, p := range pkgs {
		for _, f := range p.Files {
			for _, d := range f.Decls {
				fn, ok := d.(*ast.FuncDecl)
				if !ok || fn.Recv != nil || !fn.Name.IsExported() || fn.Type.Results == nil || len(fn.Type.Results.List) != 1 {
					continue
				}
				sel, ok := fn.Type.Results.List[0].Type.(*ast.SelectorExpr)
				if ok && sel.Sel.Name == "Condition" {
					declared[fn.Name.Name] = true
				}
			}
		}
	}
	if len(declared) < 10 {
		t.Fatalf("parsed only %d condition constructors; the declaration scan is not seeing the package", len(declared))
	}
	for name := range declared {
		if _, ok := constructorTable[name]; !ok && !notEnumerable[name] {
			t.Errorf("%s returns a metav1.Condition but is in neither constructorTable nor notEnumerable: add it, and add its row to docs/ready-reasons.json", name)
		}
	}
	for name := range constructorTable {
		if !declared[name] {
			t.Errorf("constructorTable lists %s, which the package no longer declares", name)
		}
	}
	for name := range notEnumerable {
		if !declared[name] {
			t.Errorf("notEnumerable lists %s, which the package no longer declares", name)
		}
	}
}

// Mutants: the checks above must be able to fail. Each feeds checkRows an altered copy of the real
// table and requires a complaint naming the right row.
func TestReadyReasonsChecksFireOnMutants(t *testing.T) {
	base := loadRows(t)
	if errs := checkRows(base); len(errs) > 0 {
		t.Fatalf("baseline must be clean: %v", errs)
	}
	find := func(rows []reasonRow, reason, typ string) int {
		for i, r := range rows {
			if r.Reason == reason && r.Type == typ {
				return i
			}
		}
		t.Fatalf("no %s/%s row in the table", typ, reason)
		return -1
	}
	clone := func() []reasonRow { return append([]reasonRow(nil), base...) }
	cases := []struct {
		name   string
		mutate func([]reasonRow) []reasonRow
		want   string
	}{
		{"row removed", func(r []reasonRow) []reasonRow {
			i := find(r, "CreateNotDeclared", "Ready")
			return append(r[:i], r[i+1:]...)
		}, "has no row for it"},
		{"bogus row added", func(r []reasonRow) []reasonRow {
			return append(r, reasonRow{Type: "Ready", Status: "False", Reason: "Bogus", Writer: "unstructured-runtime", ClearsBy: "outside", Since: "v1", Meaning: "x", Why: "x"})
		}, "not emitted by any constructor"},
		{"wrong writer", func(r []reasonRow) []reasonRow { r[find(r, "Creating", "Ready")].Writer = "RDC"; return r }, "writer is RDC"},
		{"Ready not-True without clearsBy", func(r []reasonRow) []reasonRow { r[find(r, "Creating", "Ready")].ClearsBy = ""; return r }, "needs clearsBy"},
		{"Ready True with clearsBy", func(r []reasonRow) []reasonRow {
			r[find(r, "UpdateNotDeclared", "Ready")].ClearsBy = "outside"
			return r
		}, "must not carry clearsBy"},
		{"clearsBy outside the enum", func(r []reasonRow) []reasonRow { r[find(r, "Creating", "Ready")].ClearsBy = "retry"; return r }, "not in the enum"},
		{"status changed", func(r []reasonRow) []reasonRow { r[find(r, "UpdateNotDeclared", "Ready")].Status = "False"; return r }, "type and status must equal the constructor's return value"},
		{"type changed", func(r []reasonRow) []reasonRow { r[find(r, "ReconcileError", "Synced")].Type = "Ready"; return r }, "type and status must equal the constructor's return value"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			errs := checkRows(c.mutate(clone()))
			if !strings.Contains(strings.Join(errs, "\n"), c.want) {
				t.Fatalf("mutant %q was not caught (want a complaint containing %q), got %v", c.name, c.want, errs)
			}
		})
	}
}
