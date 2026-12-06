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
	"path/filepath"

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

const (
	readyReasonsPath = "../../../../docs/ready-reasons.json"
	readyReasonsDoc  = "../../../../docs/ready-reasons.md"
	tableWriter      = "unstructured-runtime"
)

// reasonRow is EXACTLY the registry's row: no why, meaning or since (those live in the md table).
type reasonRow struct {
	Reason   string `json:"reason"`
	Type     string `json:"type"`
	Status   string `json:"status"`
	Writer   string `json:"writer"`
	ClearsBy string `json:"clearsBy,omitempty"`
}

// undeterminedEntry is the exact value shape of an _undetermined key: routes and why, nothing else.
type undeterminedEntry struct {
	Routes []string `json:"routes"`
	Why    string   `json:"why"`
}

type tableDoc struct {
	SchemaVersion int
	Undetermined  map[string]undeterminedEntry
	Writer        string
	Fields        map[string][]string
	Rows          []reasonRow
	TopLevelKeys  []string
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
	"ReadyPausedPending":           func() metav1.Condition { return ReadyPausedPending(1) },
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
	"ReadyNotObserved":             func() metav1.Condition { return ReadyNotObserved("m") },
	"SyncedNotObserved":            func() metav1.Condition { return SyncedNotObserved("m") },
}

// notEnumerable are exported functions returning a metav1.Condition that do not emit one fixed
// reason: FailWithReason takes the reason from its caller, WithMessage returns its argument.
var notEnumerable = map[string]bool{"FailWithReason": true, "WithMessage": true}

var rowFields = []string{"reason", "type", "status", "writer", "clearsBy"}

// parseTable decodes the registry shape strictly: top level is schemaVersion, writer, reasons and
// keys starting with "_" (ignored by the assembly); every row has exactly the row fields.
func parseTable(raw []byte) (tableDoc, []string) {
	var d tableDoc
	var errs []string
	var top map[string]json.RawMessage
	if err := json.Unmarshal(raw, &top); err != nil {
		return d, []string{"top level must be an object: " + err.Error()}
	}
	for k := range top {
		d.TopLevelKeys = append(d.TopLevelKeys, k)
		switch {
		case k == "schemaVersion" || k == "writer" || k == "reasons" || strings.HasPrefix(k, "_"):
		default:
			errs = append(errs, "unknown top-level key "+k)
		}
	}
	for _, k := range []string{"schemaVersion", "writer", "reasons", "_fields"} {
		if _, ok := top[k]; !ok {
			errs = append(errs, "missing top-level key "+k)
		}
	}
	if v, ok := top["schemaVersion"]; ok && (json.Unmarshal(v, &d.SchemaVersion) != nil || d.SchemaVersion != 1) {
		errs = append(errs, "schemaVersion must be the integer 1")
	}
	if v, ok := top["writer"]; ok {
		if json.Unmarshal(v, &d.Writer) != nil || d.Writer != tableWriter {
			errs = append(errs, "top-level writer must be "+tableWriter)
		}
	}
	if v, ok := top["_fields"]; ok {
		if json.Unmarshal(v, &d.Fields) != nil {
			errs = append(errs, "_fields must be an object of string lists")
		}
	}
	if v, ok := top["_undetermined"]; ok {
		dec := json.NewDecoder(bytes.NewReader(v))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&d.Undetermined); err != nil {
			errs = append(errs, "_undetermined must be an object keyed Type/reason whose values are exactly {routes, why}: "+err.Error())
		}
	}
	if v, ok := top["reasons"]; ok {
		dec := json.NewDecoder(bytes.NewReader(v))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&d.Rows); err != nil {
			errs = append(errs, "reasons: "+err.Error()+" (rows carry exactly "+strings.Join(rowFields, ", ")+")")
		}
	}
	return d, errs
}

func loadDoc(t *testing.T) tableDoc {
	t.Helper()
	raw, err := os.ReadFile(readyReasonsPath)
	if err != nil {
		t.Fatal(err)
	}
	d, errs := parseTable(raw)
	if len(errs) > 0 {
		t.Fatalf("docs/ready-reasons.json: %s", strings.Join(errs, "; "))
	}
	return d
}

// checkFields: _fields must classify every row field exactly once, under derived or asserted, and
// name no field the rows do not have.
func checkFields(f map[string][]string) []string {
	var errs []string
	have := map[string]bool{}
	for _, n := range rowFields {
		have[n] = true
	}
	seen := map[string]bool{}
	for _, list := range []string{"derived", "asserted"} {
		if len(f[list]) == 0 {
			errs = append(errs, "_fields."+list+" is missing or empty")
		}
		for _, n := range f[list] {
			if !have[n] {
				errs = append(errs, "_fields."+list+" lists "+n+", which the rows do not have")
			}
			if seen[n] {
				errs = append(errs, "_fields lists "+n+" twice")
			}
			seen[n] = true
		}
	}
	for n := range have {
		if !seen[n] {
			errs = append(errs, "row field "+n+" is in neither _fields list")
		}
	}
	for k := range f {
		if k != "derived" && k != "asserted" {
			errs = append(errs, "_fields."+k+" is not derived or asserted")
		}
	}
	return errs
}

// checkUndeterminedEntry: routes has at least two DISTINCT values from the route vocabulary, sorted;
// why is non-empty.
func checkUndeterminedEntry(name string, e undeterminedEntry) []string {
	var errs []string
	vocab := map[string]bool{"controller": true, "spec": true, "metadata": true, "outside": true}
	seen := map[string]bool{}
	for _, r := range e.Routes {
		if !vocab[r] {
			errs = append(errs, "_undetermined["+name+"].routes: "+r+" is not in controller|spec|metadata|outside")
		}
		if seen[r] {
			errs = append(errs, "_undetermined["+name+"].routes: "+r+" is duplicated")
		}
		seen[r] = true
	}
	if len(seen) < 2 {
		errs = append(errs, "_undetermined["+name+"].routes needs at least 2 distinct routes")
	}
	if !sort.StringsAreSorted(e.Routes) {
		errs = append(errs, "_undetermined["+name+"].routes must be sorted")
	}
	if strings.TrimSpace(e.Why) == "" {
		errs = append(errs, "_undetermined["+name+"].why must be non-empty")
	}
	return errs
}

// writtenConstructors is the set of constructor names that non-test code under pkg/ (outside the
// condition package itself) references as condition.<Name>, whether called or passed as a value. A
// row asserts "this runtime constructs this condition"; a constructor exported only for handlers
// (Available, Unavailable, ZeroEvidence) is not written by the runtime and has no row.
func writtenConstructors(t *testing.T) map[string]bool {
	t.Helper()
	written := map[string]bool{}
	conditionDir, err := filepath.Abs(".")
	if err != nil {
		t.Fatal(err)
	}
	files := 0
	err = filepath.Walk("../../../../pkg", func(path string, fi os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if fi.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		if abs, _ := filepath.Abs(filepath.Dir(path)); abs == conditionDir {
			return nil
		}
		f, perr := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if perr != nil {
			return perr
		}
		files++
		ast.Inspect(f, func(n ast.Node) bool {
			if sel, ok := n.(*ast.SelectorExpr); ok {
				if id, ok := sel.X.(*ast.Ident); ok && id.Name == "condition" {
					if _, isCtor := constructorTable[sel.Sel.Name]; isCtor {
						written[sel.Sel.Name] = true
					}
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if files < 10 || !written["Creating"] {
		t.Fatalf("scanned %d runtime files and saw Creating written=%v: the scan is not seeing the runtime's passes", files, written["Creating"])
	}
	return written
}

// checkRows is the whole rule set over the JSON, so the mutant tests can feed it altered tables.
// written is the set of constructor names the runtime's own non-test code references.
func checkRows(d tableDoc, written map[string]bool) []string {
	errs := checkFields(d.Fields)
	emitted := map[key]bool{}    // by a constructor the runtime writes
	exported := map[key]string{} // by a constructor only handlers call
	for name, f := range constructorTable {
		if c := f(); c.Type == "Ready" {
			k := key{c.Type, string(c.Status), c.Reason}
			if written[name] {
				emitted[k] = true
			} else {
				exported[k] = name
			}
		}
	}
	seen := map[key]bool{}
	for _, r := range d.Rows {
		k := key{r.Type, r.Status, r.Reason}
		if seen[k] {
			errs = append(errs, "duplicate row "+k.String())
		}
		seen[k] = true
		if name, ok := exported[k]; ok && !emitted[k] {
			errs = append(errs, "row "+k.String()+" is for condition."+name+", which no non-test runtime code writes: a row asserts this runtime constructs the condition, so a handler's write belongs in the handler's own file")
		} else if !emitted[k] {
			msg := "row " + k.String() + " is not emitted by any constructor in this package"
			for e := range emitted {
				if e.reason == r.Reason {
					msg += " (a constructor emits reason " + r.Reason + " as " + e.String() + ": type and status must equal the constructor's return value)"
				}
			}
			errs = append(errs, msg)
		}
		if r.Writer != d.Writer {
			errs = append(errs, "row "+k.String()+": writer is "+r.Writer+", want the top-level "+d.Writer)
		}
		switch {
		case r.Status != "True" && r.ClearsBy == "":
			errs = append(errs, "row "+k.String()+": status is not True, so clearsBy is required")
		case r.Status == "True" && r.ClearsBy != "":
			errs = append(errs, "row "+k.String()+": status is True, so clearsBy must be absent")
		}
		if r.ClearsBy != "" {
			switch r.ClearsBy {
			case "controller", "outside", "spec", "metadata", "deliberate", "undetermined":
			default:
				errs = append(errs, "row "+k.String()+": clearsBy "+r.ClearsBy+" is not in the enum")
			}
		}
		if r.Type != "Ready" {
			errs = append(errs, "row "+k.String()+": registry v1 holds Ready rows only; Synced rows belong in docs/ready-reasons.md")
		}
		// BOTH DIRECTIONS: undetermined <=> named in _undetermined (Type/reason).
		_, listed := d.Undetermined[r.Type+"/"+r.Reason]
		if r.ClearsBy == "undetermined" && !listed {
			errs = append(errs, "row "+k.String()+": clearsBy undetermined but not named in _undetermined")
		}
		if r.ClearsBy != "undetermined" && listed {
			errs = append(errs, "row "+k.String()+": named in _undetermined but clearsBy is "+r.ClearsBy)
		}
	}
	rowNames := map[string]bool{}
	for _, r := range d.Rows {
		rowNames[r.Type+"/"+r.Reason] = true
	}
	for name, why := range d.Undetermined {
		if !rowNames[name] {
			errs = append(errs, "_undetermined names "+name+", which is not a row")
		}
		errs = append(errs, checkUndeterminedEntry(name, why)...)
	}
	for k := range emitted {
		if !seen[k] {
			errs = append(errs, "the runtime writes "+k.String()+" but docs/ready-reasons.json has no row for it")
		}
	}
	sort.Strings(errs)
	return errs
}

// docRows parses the md tables: | type | status | reason | clearsBy | since | meaning | why |, grouped
// by the "## Ready" or "## Synced" heading above them.
func docRows(md string) (map[string]map[key]string, []string) {
	out := map[string]map[key]string{"Ready": {}, "Synced": {}}
	var errs []string
	section := ""
	for _, line := range strings.Split(md, "\n") {
		switch {
		case strings.HasPrefix(line, "## Ready"):
			section = "Ready"
		case strings.HasPrefix(line, "## Synced"):
			section = "Synced"
		case strings.HasPrefix(line, "## "):
			section = ""
		case strings.HasPrefix(line, "| "):
			cells := strings.Split(strings.TrimSuffix(strings.TrimPrefix(line, "| "), " |"), " | ")
			if len(cells) != 7 {
				errs = append(errs, "md table row without 7 cells: "+line)
				continue
			}
			if cells[0] == "type" {
				continue
			}
			if section == "" {
				errs = append(errs, "md table row outside the Ready and Synced sections: "+line)
				continue
			}
			k := key{cells[0], cells[1], cells[2]}
			if k.typ != section {
				errs = append(errs, "md "+section+" section holds "+k.String())
			}
			if _, dup := out[section][k]; dup {
				errs = append(errs, "md table lists "+k.String()+" twice")
			}
			out[section][k] = strings.TrimSpace(cells[6])
		}
	}
	return out, errs
}

// checkDoc: the md Ready section's (type, status, reason) set equals the JSON's; the md Synced
// section's set equals what the Synced constructors return, so no constructor goes unaccounted; and
// every not-True row in either section has a non-empty why.
func checkDoc(d tableDoc, md string) []string {
	sections, errs := docRows(md)
	if !strings.HasPrefix(md, "---\n") {
		errs = append(errs, "docs/ready-reasons.md needs YAML frontmatter")
	}
	jsonSet := map[key]bool{}
	for _, r := range d.Rows {
		jsonSet[key{r.Type, r.Status, r.Reason}] = true
	}
	for k := range jsonSet {
		if _, ok := sections["Ready"][k]; !ok {
			errs = append(errs, "md Ready section has no row for "+k.String())
		}
	}
	for k := range sections["Ready"] {
		if !jsonSet[k] {
			errs = append(errs, "md Ready section lists "+k.String()+", which the JSON does not")
		}
	}
	syncedEmitted := map[key]bool{}
	for _, f := range constructorTable {
		if c := f(); c.Type == "Synced" {
			syncedEmitted[key{c.Type, string(c.Status), c.Reason}] = true
		}
	}
	for k := range syncedEmitted {
		if _, ok := sections["Synced"][k]; !ok {
			errs = append(errs, "md Synced section has no row for "+k.String()+", which a constructor emits")
		}
	}
	for k := range sections["Synced"] {
		if !syncedEmitted[k] {
			errs = append(errs, "md Synced section lists "+k.String()+", which no constructor emits")
		}
	}
	for _, sec := range []string{"Ready", "Synced"} {
		for k, why := range sections[sec] {
			if k.status != "True" && why == "" {
				errs = append(errs, "md table row "+k.String()+" needs a why")
			}
		}
	}
	sort.Strings(errs)
	return errs
}

func TestReadyReasonsTableMatchesConstructors(t *testing.T) {
	if errs := checkRows(loadDoc(t), writtenConstructors(t)); len(errs) > 0 {
		t.Fatalf("docs/ready-reasons.json is out of step with pkg/tools/unstructured/condition:\n  %s", strings.Join(errs, "\n  "))
	}
}

func TestReadyReasonsDocMatchesJSON(t *testing.T) {
	md, err := os.ReadFile(readyReasonsDoc)
	if err != nil {
		t.Fatal(err)
	}
	if errs := checkDoc(loadDoc(t), string(md)); len(errs) > 0 {
		t.Fatalf("docs/ready-reasons.md:\n  %s", strings.Join(errs, "\n  "))
	}
}

func TestRowFieldsMatchStruct(t *testing.T) {
	var want []string
	rt := reflect.TypeOf(reasonRow{})
	for i := 0; i < rt.NumField(); i++ {
		want = append(want, strings.Split(rt.Field(i).Tag.Get("json"), ",")[0])
	}
	if strings.Join(want, ",") != strings.Join(rowFields, ",") {
		t.Fatalf("rowFields %v out of step with reasonRow %v", rowFields, want)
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

// Mutants: the checks above must be able to fail. Each feeds the rules an altered copy of the real
// files and requires a complaint naming the right thing.
func TestReadyReasonsChecksFireOnMutants(t *testing.T) {
	raw, err := os.ReadFile(readyReasonsPath)
	if err != nil {
		t.Fatal(err)
	}
	mdRaw, err := os.ReadFile(readyReasonsDoc)
	if err != nil {
		t.Fatal(err)
	}
	md := string(mdRaw)
	base, perrs := parseTable(raw)
	written := writtenConstructors(t)
	if errs := append(perrs, append(checkRows(base, written), checkDoc(base, md)...)...); len(errs) > 0 {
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
	clone := func() tableDoc {
		d := base
		d.Rows = append([]reasonRow(nil), base.Rows...)
		d.Undetermined = map[string]undeterminedEntry{}
		for k, v := range base.Undetermined {
			v.Routes = append([]string(nil), v.Routes...)
			d.Undetermined[k] = v
		}
		d.Fields = map[string][]string{}
		for k, v := range base.Fields {
			d.Fields[k] = append([]string(nil), v...)
		}
		return d
	}
	rowCases := []struct {
		name   string
		mutate func(*tableDoc)
		want   string
	}{
		{"row removed", func(d *tableDoc) {
			i := find(d.Rows, "CreateNotDeclared", "Ready")
			d.Rows = append(d.Rows[:i], d.Rows[i+1:]...)
		}, "has no row for it"},
		{"duplicate (type, status, reason) triple", func(d *tableDoc) {
			// ReconcilePaused is legitimately two rows (True and Unknown); the SAME triple twice is not.
			d.Rows = append(d.Rows, d.Rows[find(d.Rows, "ReconcilePaused", "Ready")])
		}, "duplicate row Ready/True/ReconcilePaused"},
		{"row for a constructor the runtime never writes (Unavailable)", func(d *tableDoc) {
			d.Rows = append(d.Rows, reasonRow{Type: "Ready", Status: "False", Reason: "Unavailable", Writer: tableWriter, ClearsBy: "controller"})
		}, "which no non-test runtime code writes"},
		{"row for a constructor the runtime never writes (ZeroEvidence)", func(d *tableDoc) {
			d.Rows = append(d.Rows, reasonRow{Type: "Ready", Status: "Unknown", Reason: "ZeroEvidence", Writer: tableWriter, ClearsBy: "deliberate"})
		}, "which no non-test runtime code writes"},
		{"undetermined row not listed", func(d *tableDoc) { delete(d.Undetermined, "Ready/CreateNotDeclared") }, "not named in _undetermined"},
		{"listed in _undetermined but not undetermined", func(d *tableDoc) { d.Rows[find(d.Rows, "CreateNotDeclared", "Ready")].ClearsBy = "outside" }, "named in _undetermined but clearsBy is outside"},
		{"_undetermined names a ghost", func(d *tableDoc) {
			d.Undetermined["Ready/Ghost"] = undeterminedEntry{Routes: []string{"outside", "spec"}, Why: "x"}
		}, "which is not a row"},
		{"_undetermined routes unsorted", func(d *tableDoc) {
			d.Undetermined["Ready/CreateNotDeclared"] = undeterminedEntry{Routes: []string{"spec", "outside"}, Why: "w"}
		}, "routes must be sorted"},
		{"_undetermined single route", func(d *tableDoc) {
			d.Undetermined["Ready/CreateNotDeclared"] = undeterminedEntry{Routes: []string{"spec"}, Why: "w"}
		}, "needs at least 2 distinct routes"},
		{"_undetermined duplicated route", func(d *tableDoc) {
			d.Undetermined["Ready/CreateNotDeclared"] = undeterminedEntry{Routes: []string{"outside", "outside"}, Why: "w"}
		}, "is duplicated"},
		{"_undetermined route outside the vocabulary", func(d *tableDoc) {
			d.Undetermined["Ready/CreateNotDeclared"] = undeterminedEntry{Routes: []string{"deliberate", "outside"}, Why: "w"}
		}, "is not in controller|spec|metadata|outside"},
		{"_undetermined empty why", func(d *tableDoc) {
			d.Undetermined["Ready/CreateNotDeclared"] = undeterminedEntry{Routes: []string{"outside", "spec"}, Why: " "}
		}, "why must be non-empty"},
		{"bogus row added", func(d *tableDoc) {
			d.Rows = append(d.Rows, reasonRow{Type: "Ready", Status: "False", Reason: "Bogus", Writer: tableWriter, ClearsBy: "outside"})
		}, "not emitted by any constructor"},
		{"row writer differs from top-level", func(d *tableDoc) { d.Rows[find(d.Rows, "Creating", "Ready")].Writer = "RDC" }, "writer is RDC"},
		{"Ready False without clearsBy", func(d *tableDoc) { d.Rows[find(d.Rows, "Creating", "Ready")].ClearsBy = "" }, "clearsBy is required"},
		{"True row with clearsBy", func(d *tableDoc) { d.Rows[find(d.Rows, "UpdateNotDeclared", "Ready")].ClearsBy = "outside" }, "clearsBy must be absent"},
		{"clearsBy outside the enum", func(d *tableDoc) { d.Rows[find(d.Rows, "Creating", "Ready")].ClearsBy = "retry" }, "not in the enum"},
		{"status flipped", func(d *tableDoc) { d.Rows[find(d.Rows, "UpdateNotDeclared", "Ready")].Status = "False" }, "type and status must equal the constructor's return value"},
		{"type changed to Synced", func(d *tableDoc) { d.Rows[find(d.Rows, "Creating", "Ready")].Type = "Synced" }, "registry v1 holds Ready rows only"},
		{"Synced row in the JSON", func(d *tableDoc) {
			d.Rows = append(d.Rows, reasonRow{Type: "Synced", Status: "False", Reason: "ReconcileError", Writer: tableWriter, ClearsBy: "controller"})
		}, "registry v1 holds Ready rows only"},
		{"_fields drops a field", func(d *tableDoc) { d.Fields["asserted"] = nil }, "_fields.asserted is missing or empty"},
		{"_fields lists a ghost", func(d *tableDoc) { d.Fields["derived"] = append(d.Fields["derived"], "ghost") }, "which the rows do not have"},
	}
	for _, c := range rowCases {
		t.Run(c.name, func(t *testing.T) {
			d := clone()
			c.mutate(&d)
			if !strings.Contains(strings.Join(checkRows(d, written), "\n"), c.want) {
				t.Fatalf("mutant %q not caught (want %q), got %v", c.name, c.want, checkRows(d, written))
			}
		})
	}

	rawCases := []struct {
		name string
		edit func(string) string
		want string
	}{
		{"extra row key", func(s string) string {
			return strings.Replace(s, `"reason": "Creating",`, `"reason": "Creating", "why": "x",`, 1)
		}, "unknown field"},
		{"unknown top-level key", func(s string) string {
			return strings.Replace(s, `"schemaVersion": 1,`, `"schemaVersion": 1, "extra": 1,`, 1)
		}, "unknown top-level key extra"},
		{"underscore top-level key allowed", func(s string) string {
			return strings.Replace(s, `"schemaVersion": 1,`, `"schemaVersion": 1, "_note": 1,`, 1)
		}, ""},
		{"_undetermined extra key", func(s string) string {
			return strings.Replace(s, `"routes": [`, `"extra": 1, "routes": [`, 1)
		}, "unknown field"},
		{"_undetermined old sentence form", func(s string) string {
			i := strings.Index(s, `"Ready/CreateNotDeclared": {`)
			j := strings.Index(s[i:], "}")
			return s[:i] + `"Ready/CreateNotDeclared": "undetermined: x"` + s[i+j+1:]
		}, "exactly {routes, why}"},
		{"missing _fields", func(s string) string { return strings.Replace(s, `"_fields"`, `"_other"`, 1) }, "missing top-level key _fields"},
		{"wrong top-level writer", func(s string) string {
			return strings.Replace(s, `"writer": "unstructured-runtime",`, `"writer": "x",`, 1)
		}, "top-level writer must be"},
		{"schemaVersion not 1", func(s string) string { return strings.Replace(s, `"schemaVersion": 1`, `"schemaVersion": 2`, 1) }, "schemaVersion must be"},
	}
	for _, c := range rawCases {
		t.Run(c.name, func(t *testing.T) {
			edited := c.edit(string(raw))
			if edited == string(raw) {
				t.Fatal("the mutation did not change the file: the instrument is blind")
			}
			_, errs := parseTable([]byte(edited))
			got := strings.Join(errs, "\n")
			if c.want == "" && got != "" || c.want != "" && !strings.Contains(got, c.want) {
				t.Fatalf("mutant %q: want %q, got %q", c.name, c.want, got)
			}
		})
	}

	mdCases := []struct {
		name string
		edit func(string) string
		want string
	}{
		{"md row removed", func(s string) string { return dropLine(s, "| Ready | False | CreateNotDeclared |") }, "md Ready section has no row for Ready/False/CreateNotDeclared"},
		{"md extra Ready row", func(s string) string {
			return strings.Replace(s, "## Synced", "| Ready | False | Bogus | outside | v1 | m | w |\n\n## Synced", 1)
		}, "which the JSON does not"},
		{"md Synced row removed", func(s string) string { return dropLine(s, "| Synced | False | ReconcileDeferred |") }, "md Synced section has no row for Synced/False/ReconcileDeferred"},
		{"md Synced bogus row", func(s string) string { return s + "| Synced | False | Bogus |  | v1 | m | w |\n" }, "which no constructor emits"},
		{"md why emptied", func(s string) string { return emptyWhy(s, "| Ready | False | CreateNotDeclared |") }, "needs a why"},
		{"md frontmatter dropped", func(s string) string { return strings.TrimPrefix(s, "---\n") }, "frontmatter"},
	}
	for _, c := range mdCases {
		t.Run(c.name, func(t *testing.T) {
			edited := c.edit(md)
			if edited == md {
				t.Fatal("the mutation did not change the file: the instrument is blind")
			}
			if got := strings.Join(checkDoc(base, edited), "\n"); !strings.Contains(got, c.want) {
				t.Fatalf("mutant %q: want %q, got %q", c.name, c.want, got)
			}
		})
	}
}

func dropLine(s, prefix string) string {
	var out []string
	for _, l := range strings.Split(s, "\n") {
		if !strings.HasPrefix(l, prefix) {
			out = append(out, l)
		}
	}
	return strings.Join(out, "\n")
}

func emptyWhy(s, prefix string) string {
	lines := strings.Split(s, "\n")
	for i, l := range lines {
		if strings.HasPrefix(l, prefix) {
			cells := strings.Split(l, " | ")
			cells[len(cells)-1] = " |"
			lines[i] = strings.Join(cells, " | ")
			lines[i] = strings.Replace(lines[i], " |  |", " |  |", 1)
		}
	}
	return strings.Join(lines, "\n")
}
