package anansi_test

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const (
	rootModulePath           = "github.com/ShellMonster/anansi-spider"
	extImportPref            = rootModulePath + "/ext/"
	maxProductionGoFileLines = 500
)

// TestArchitectureGuard enforces ADR-01 module boundaries, root directory
// hygiene, AGENTS.md Go bans, and the 500-line production file modularity cap
// across the root module (anansi/, internal/, cmd/, testkit/, examples/) and
// all ext/* submodules using pure stdlib go/ast.
func TestArchitectureGuard(t *testing.T) {
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	repoRoot, err := findRepoRoot(cwd)
	if err != nil {
		t.Fatalf("locate repo root from %s: %v", cwd, err)
	}

	t.Run("RootGoModZeroRequires", func(t *testing.T) {
		raw, err := os.ReadFile(filepath.Join(repoRoot, "go.mod"))
		if err != nil {
			t.Fatalf("read root go.mod: %v", err)
		}
		if violations := checkRootGoModZeroRequires(string(raw)); len(violations) > 0 {
			t.Fatalf("root go.mod ADR-01 violations:\n%s", strings.Join(violations, "\n"))
		}
	})

	var allGoFiles []string
	var prodGoFiles []string
	var allRelSlash []string
	var anansiFiles, extFiles int
	err = filepath.WalkDir(repoRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			name := d.Name()
			if name == ".git" || name == "vendor" || name == "node_modules" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(d.Name(), ".go") {
			return nil
		}
		rel, err := filepath.Rel(repoRoot, path)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(rel)
		allGoFiles = append(allGoFiles, path)
		allRelSlash = append(allRelSlash, relSlash)
		if strings.HasPrefix(relSlash, "anansi/") {
			anansiFiles++
		} else if strings.HasPrefix(relSlash, "ext/") {
			extFiles++
		}
		if !strings.HasSuffix(d.Name(), "_test.go") {
			prodGoFiles = append(prodGoFiles, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk repo: %v", err)
	}
	if anansiFiles == 0 || extFiles == 0 {
		t.Fatalf("incomplete repo scan under %s: found %d anansi/*.go and %d ext/*/*.go files", repoRoot, anansiFiles, extFiles)
	}
	t.Logf("scanned %d Go files (%d production; %d in anansi/, %d in ext/*) under %s", len(allGoFiles), len(prodGoFiles), anansiFiles, extFiles, repoRoot)

	t.Run("NoRootGoFiles", func(t *testing.T) {
		if violations := checkNoRootGoFiles(allRelSlash); len(violations) > 0 {
			t.Fatalf("repo root must contain zero .go files:\n%s", strings.Join(violations, "\n"))
		}
	})

	t.Run("NoCrossExtOrRootToExtImports", func(t *testing.T) {
		var violations []string
		for _, path := range allGoFiles {
			rel, err := filepath.Rel(repoRoot, path)
			if err != nil {
				t.Fatalf("rel path %s: %v", path, err)
			}
			src, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", rel, err)
			}
			violations = append(violations, checkModuleImportBoundaries(filepath.ToSlash(rel), src)...)
		}
		if len(violations) > 0 {
			t.Fatalf("ADR-01 import boundary violations:\n%s", strings.Join(violations, "\n"))
		}
	})

	t.Run("GoBansAndBoundedGlobalSyncMap", func(t *testing.T) {
		var violations []string
		for _, path := range prodGoFiles {
			rel, err := filepath.Rel(repoRoot, path)
			if err != nil {
				t.Fatalf("rel path %s: %v", path, err)
			}
			src, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", rel, err)
			}
			violations = append(violations, checkProdSourceAST(filepath.ToSlash(rel), src)...)
		}
		if len(violations) > 0 {
			t.Fatalf("Go ban / architecture guard violations:\n%s", strings.Join(violations, "\n"))
		}
	})

	t.Run("MaxProductionGoFileLines", func(t *testing.T) {
		var violations []string
		for _, path := range prodGoFiles {
			rel, err := filepath.Rel(repoRoot, path)
			if err != nil {
				t.Fatalf("rel path %s: %v", path, err)
			}
			src, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", rel, err)
			}
			violations = append(violations, checkProdFileLineLimit(filepath.ToSlash(rel), src, maxProductionGoFileLines)...)
		}
		if len(violations) > 0 {
			t.Fatalf("production Go file line-cap violations:\n%s", strings.Join(violations, "\n"))
		}
	})
}

func findRepoRoot(start string) (string, error) {
	dir, err := filepath.Abs(start)
	if err != nil {
		return "", err
	}
	wantModule := "module " + rootModulePath
	for {
		raw, err := os.ReadFile(filepath.Join(dir, "go.mod"))
		if err == nil {
			for line := range strings.SplitSeq(string(raw), "\n") {
				if strings.TrimSpace(line) == wantModule {
					return dir, nil
				}
			}
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("root go.mod declaring %q not found above %s", wantModule, start)
		}
		dir = parent
	}
}

func checkNoRootGoFiles(relSlashPaths []string) []string {
	var violations []string
	for _, rel := range relSlashPaths {
		if !strings.Contains(rel, "/") && strings.HasSuffix(rel, ".go") {
			violations = append(violations, fmt.Sprintf("%s: .go files are forbidden at repository root (move under anansi/ or a subpackage)", rel))
		}
	}
	return violations
}

func countSourceLines(src []byte) int {
	if len(src) == 0 {
		return 0
	}
	lines := bytes.Count(src, []byte{'\n'})
	if src[len(src)-1] != '\n' {
		lines++
	}
	return lines
}

func checkProdFileLineLimit(filename string, src []byte, maxLines int) []string {
	lines := countSourceLines(src)
	if lines > maxLines {
		return []string{fmt.Sprintf("%s: %d lines exceeds %d-line production Go file cap", filename, lines, maxLines)}
	}
	return nil
}

func checkRootGoModZeroRequires(content string) []string {
	var violations []string
	for i, line := range strings.Split(content, "\n") {
		if idx := strings.Index(line, "//"); idx >= 0 {
			line = line[:idx]
		}
		trimmed := strings.TrimSpace(line)
		if trimmed == "require" || strings.HasPrefix(trimmed, "require ") || strings.HasPrefix(trimmed, "require(") || strings.HasPrefix(trimmed, "require\t") {
			violations = append(violations, fmt.Sprintf("go.mod:%d: forbidden require directive in root module: %s", i+1, trimmed))
		}
	}
	return violations
}

func checkModuleImportBoundaries(relSlashPath string, src []byte) []string {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, relSlashPath, src, parser.ImportsOnly)
	if err != nil {
		return []string{fmt.Sprintf("%s: parse error: %v", relSlashPath, err)}
	}

	// Standalone benchmark harness (benchmarks/go.mod), cross-module E2E suite
	// (e2e/go.mod), and extension examples (examples/ext/go.mod) live outside
	// root go.mod and go.work and intentionally exercise root anansi alongside
	// ext/* modules.
	if strings.HasPrefix(relSlashPath, "benchmarks/") ||
		strings.HasPrefix(relSlashPath, "e2e/") ||
		strings.HasPrefix(relSlashPath, "examples/ext/") {
		return nil
	}

	var ownExt string
	if strings.HasPrefix(relSlashPath, "ext/") {
		rest := strings.TrimPrefix(relSlashPath, "ext/")
		if slash := strings.IndexByte(rest, '/'); slash > 0 {
			ownExt = rest[:slash]
		}
	}

	var violations []string
	for _, imp := range file.Imports {
		importPath, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			continue
		}
		if !strings.HasPrefix(importPath, extImportPref) {
			continue
		}
		targetRest := strings.TrimPrefix(importPath, extImportPref)
		targetExt := targetRest
		if slash := strings.IndexByte(targetRest, '/'); slash >= 0 {
			targetExt = targetRest[:slash]
		}
		pos := fset.Position(imp.Pos())
		if ownExt == "" {
			violations = append(violations, fmt.Sprintf("%s:%d: root module must not import ext/%s (%q)", relSlashPath, pos.Line, targetExt, importPath))
		} else if targetExt != ownExt {
			violations = append(violations, fmt.Sprintf("%s:%d: ext/%s must not import ext/%s (%q)", relSlashPath, pos.Line, ownExt, targetExt, importPath))
		}
	}
	return violations
}

func checkProdSourceAST(filename string, src []byte) []string {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, filename, src, parser.ParseComments)
	if err != nil {
		return []string{fmt.Sprintf("%s: parse error: %v", filename, err)}
	}

	contextAliases := importAliasesFor(file, "context")
	syncAliases := importAliasesFor(file, "sync")

	var violations []string

	// Rules 3, 4, 5 via AST inspection.
	ast.Inspect(file, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.StructType:
			if node.Fields == nil {
				return true
			}
			for _, field := range node.Fields.List {
				if isContextType(field.Type, contextAliases) {
					pos := fset.Position(field.Pos())
					violations = append(violations, fmt.Sprintf("%s:%d: struct field stores context.Context (Go Ban #1)", filename, pos.Line))
				}
			}
		case *ast.ArrayType:
			if node.Len == nil && isMapStringAny(node.Elt) {
				pos := fset.Position(node.Pos())
				violations = append(violations, fmt.Sprintf("%s:%d: forbidden []map[string]any type (Go Ban #2)", filename, pos.Line))
			}
		case *ast.SelectorExpr:
			if node.Sel != nil && node.Sel.Name == "MethodByName" {
				pos := fset.Position(node.Pos())
				violations = append(violations, fmt.Sprintf("%s:%d: forbidden MethodByName usage (Go Ban #3)", filename, pos.Line))
			}
		}
		return true
	})

	// Rule 6: package-level sync.Map variables must document boundedness via
	// a comment containing "bounded:" or "per-type:".
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.VAR {
			continue
		}
		for _, spec := range gen.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			if !isSyncMapValueSpec(vs, syncAliases) {
				continue
			}
			if !hasBoundedComment(gen, vs) {
				pos := fset.Position(vs.Pos())
				violations = append(violations, fmt.Sprintf("%s:%d: package-level sync.Map variable must have a comment containing 'bounded:' or 'per-type:'", filename, pos.Line))
			}
		}
	}

	return violations
}

func importAliasesFor(file *ast.File, pkgPath string) map[string]struct{} {
	aliases := make(map[string]struct{})
	defaultName := pkgPath
	if idx := strings.LastIndexByte(pkgPath, '/'); idx >= 0 {
		defaultName = pkgPath[idx+1:]
	}
	for _, imp := range file.Imports {
		p, err := strconv.Unquote(imp.Path.Value)
		if err != nil || p != pkgPath {
			continue
		}
		if imp.Name != nil {
			if imp.Name.Name != "_" && imp.Name.Name != "." {
				aliases[imp.Name.Name] = struct{}{}
			}
		} else {
			aliases[defaultName] = struct{}{}
		}
	}
	return aliases
}

func isContextType(expr ast.Expr, contextAliases map[string]struct{}) bool {
	if len(contextAliases) == 0 || expr == nil {
		return false
	}
	if star, ok := expr.(*ast.StarExpr); ok {
		expr = star.X
	}
	sel, ok := expr.(*ast.SelectorExpr)
	if !ok || sel.Sel == nil || sel.Sel.Name != "Context" {
		return false
	}
	id, ok := sel.X.(*ast.Ident)
	if !ok {
		return false
	}
	_, match := contextAliases[id.Name]
	return match
}

func isMapStringAny(expr ast.Expr) bool {
	m, ok := expr.(*ast.MapType)
	if !ok {
		return false
	}
	keyIdent, ok := m.Key.(*ast.Ident)
	if !ok || keyIdent.Name != "string" {
		return false
	}
	switch val := m.Value.(type) {
	case *ast.Ident:
		return val.Name == "any"
	case *ast.InterfaceType:
		return val.Methods == nil || len(val.Methods.List) == 0
	default:
		return false
	}
}

func isSyncMapType(expr ast.Expr, syncAliases map[string]struct{}) bool {
	if len(syncAliases) == 0 || expr == nil {
		return false
	}
	if star, ok := expr.(*ast.StarExpr); ok {
		expr = star.X
	}
	sel, ok := expr.(*ast.SelectorExpr)
	if !ok || sel.Sel == nil || sel.Sel.Name != "Map" {
		return false
	}
	id, ok := sel.X.(*ast.Ident)
	if !ok {
		return false
	}
	_, match := syncAliases[id.Name]
	return match
}

func isSyncMapValueSpec(vs *ast.ValueSpec, syncAliases map[string]struct{}) bool {
	if isSyncMapType(vs.Type, syncAliases) {
		return true
	}
	for _, val := range vs.Values {
		switch e := val.(type) {
		case *ast.CompositeLit:
			if isSyncMapType(e.Type, syncAliases) {
				return true
			}
		case *ast.UnaryExpr:
			if lit, ok := e.X.(*ast.CompositeLit); ok && isSyncMapType(lit.Type, syncAliases) {
				return true
			}
		case *ast.CallExpr:
			if id, ok := e.Fun.(*ast.Ident); ok && id.Name == "new" && len(e.Args) == 1 && isSyncMapType(e.Args[0], syncAliases) {
				return true
			}
		}
	}
	return false
}

func hasBoundedComment(gen *ast.GenDecl, vs *ast.ValueSpec) bool {
	checkGroup := func(cg *ast.CommentGroup) bool {
		if cg == nil {
			return false
		}
		text := strings.ToLower(cg.Text())
		return strings.Contains(text, "bounded:") || strings.Contains(text, "per-type:")
	}
	if checkGroup(vs.Comment) || checkGroup(vs.Doc) {
		return true
	}
	if len(gen.Specs) == 1 && checkGroup(gen.Doc) {
		return true
	}
	return false
}

// TestArchGuardDetectsSyntheticViolations proves each of the 7 architecture
// guard rules catches real violations and permits valid constructs.
func TestArchGuardDetectsSyntheticViolations(t *testing.T) {
	t.Run("Rule1_RootGoModRequire", func(t *testing.T) {
		bad := "module github.com/ShellMonster/anansi-spider\n\ngo 1.27.3\n\nrequire github.com/example/foo v1.0.0\n"
		if got := checkRootGoModZeroRequires(bad); len(got) == 0 {
			t.Fatal("expected Rule 1 to flag require directive")
		}
		good := "module github.com/ShellMonster/anansi-spider\n\n// require comment only\ngo 1.27.3\n"
		if got := checkRootGoModZeroRequires(good); len(got) != 0 {
			t.Fatalf("expected clean go.mod to pass, got %v", got)
		}
	})

	t.Run("Rule2_ExtCrossImport", func(t *testing.T) {
		bad := []byte(`package sql
import _ "github.com/ShellMonster/anansi-spider/ext/redis"
`)
		if got := checkModuleImportBoundaries("ext/sql/bad.go", bad); len(got) == 0 {
			t.Fatal("expected Rule 2 to flag ext/sql importing ext/redis")
		}
		badRoot := []byte(`package anansi
import _ "github.com/ShellMonster/anansi-spider/ext/rod"
`)
		if got := checkModuleImportBoundaries("anansi/bad.go", badRoot); len(got) == 0 {
			t.Fatal("expected Rule 2 to flag root module package anansi importing ext/rod")
		}
		goodSelf := []byte(`package redis_test
import _ "github.com/ShellMonster/anansi-spider/ext/redis"
`)
		if got := checkModuleImportBoundaries("ext/redis/ok_test.go", goodSelf); len(got) != 0 {
			t.Fatalf("expected ext/redis self-import to pass, got %v", got)
		}
		goodBench := []byte(`package benchmarks
import (
	_ "github.com/ShellMonster/anansi-spider/ext/selector"
	_ "github.com/ShellMonster/anansi-spider/ext/tls"
)
`)
		if got := checkModuleImportBoundaries("benchmarks/micro_bench_test.go", goodBench); len(got) != 0 {
			t.Fatalf("expected standalone benchmarks module import to pass, got %v", got)
		}
		goodE2E := []byte(`package e2e_test
import (
	_ "github.com/ShellMonster/anansi-spider/anansi"
	_ "github.com/ShellMonster/anansi-spider/ext/redis"
	_ "github.com/ShellMonster/anansi-spider/ext/rod"
	_ "github.com/ShellMonster/anansi-spider/ext/selector"
	_ "github.com/ShellMonster/anansi-spider/ext/tls"
	_ "github.com/ShellMonster/anansi-spider/testkit"
)
`)
		if got := checkModuleImportBoundaries("e2e/client_stack_test.go", goodE2E); len(got) != 0 {
			t.Fatalf("expected standalone e2e module import to pass, got %v", got)
		}
		// Ensure prefix lookalikes (e.g. anansi/e2e_test.go) remain strictly blocked.
		if got := checkModuleImportBoundaries("anansi/e2e_test.go", goodE2E); len(got) == 0 {
			t.Fatal("expected anansi/e2e_test.go importing ext/* to be rejected")
		}
		goodExtExample := []byte(`package main
import (
	_ "github.com/ShellMonster/anansi-spider/anansi"
	_ "github.com/ShellMonster/anansi-spider/ext/selector"
)
`)
		if got := checkModuleImportBoundaries("examples/ext/selector_markdown/main.go", goodExtExample); len(got) != 0 {
			t.Fatalf("expected standalone examples/ext module import to pass, got %v", got)
		}
		if got := checkModuleImportBoundaries("examples/air_spider/main.go", goodExtExample); len(got) == 0 {
			t.Fatal("expected root examples/* importing ext/* to be rejected")
		}
		if got := checkModuleImportBoundaries("examples/ext_bad/main.go", goodExtExample); len(got) == 0 {
			t.Fatal("expected examples/ext_bad/* prefix lookalike importing ext/* to be rejected")
		}
	})

	t.Run("Rule3_ContextInStruct", func(t *testing.T) {
		bad := []byte(`package p
import myctx "context"
type badStruct struct {
	ctx myctx.Context
}
`)
		if got := checkProdSourceAST("bad.go", bad); len(got) == 0 {
			t.Fatal("expected Rule 3 to flag context.Context struct field")
		}
		good := []byte(`package p
import "context"
func ok(ctx context.Context) error { return ctx.Err() }
`)
		if got := checkProdSourceAST("good.go", good); len(got) != 0 {
			t.Fatalf("expected function ctx parameter to pass, got %v", got)
		}
	})

	t.Run("Rule4_SliceMapStringAny", func(t *testing.T) {
		for _, typ := range []string{"[]map[string]any", "[]map[string]interface{}"} {
			bad := []byte("package p\nfunc f(rows " + typ + ") {}\n")
			if got := checkProdSourceAST("bad.go", bad); len(got) == 0 {
				t.Fatalf("expected Rule 4 to flag %s", typ)
			}
		}
	})

	t.Run("Rule5_ReflectMethodByName", func(t *testing.T) {
		bad := []byte(`package p
import "reflect"
func f(v reflect.Value) { _ = v.MethodByName("TableName") }
`)
		if got := checkProdSourceAST("bad.go", bad); len(got) == 0 {
			t.Fatal("expected Rule 5 to flag reflect.MethodByName")
		}
	})

	t.Run("Rule6_UnboundedPackageSyncMap", func(t *testing.T) {
		bad := []byte(`package p
import "sync"
var leakyCache sync.Map
`)
		if got := checkProdSourceAST("bad.go", bad); len(got) == 0 {
			t.Fatal("expected Rule 6 to flag uncommented package-level sync.Map")
		}

		goodPerType := []byte(`package p
import "sync"
var schemaCache sync.Map // per-type: keyed by reflect.Type
`)
		if got := checkProdSourceAST("good1.go", goodPerType); len(got) != 0 {
			t.Fatalf("expected per-type sync.Map to pass, got %v", got)
		}

		goodBounded := []byte(`package p
import "sync"
// bounded: fixed enum keys only
var enumCache = &sync.Map{}
`)
		if got := checkProdSourceAST("good2.go", goodBounded); len(got) != 0 {
			t.Fatalf("expected bounded sync.Map to pass, got %v", got)
		}
	})

	t.Run("Rule7_MaxProductionGoFileLines", func(t *testing.T) {
		atLimit := []byte("package p\n" + strings.Repeat("// line\n", maxProductionGoFileLines-1))
		if got := checkProdFileLineLimit("ok.go", atLimit, maxProductionGoFileLines); len(got) != 0 {
			t.Fatalf("expected %d-line file to pass, got %v", maxProductionGoFileLines, got)
		}

		overLimit := []byte("package p\n" + strings.Repeat("// line\n", maxProductionGoFileLines))
		got := checkProdFileLineLimit("ext/redis/oversized.go", overLimit, maxProductionGoFileLines)
		if len(got) != 1 {
			t.Fatalf("expected 1 violation for 501-line file, got %v", got)
		}
		for _, want := range []string{"ext/redis/oversized.go", "501", "500"} {
			if !strings.Contains(got[0], want) {
				t.Fatalf("expected violation %q to mention %q", got[0], want)
			}
		}

		overNoTrailingNewline := []byte("package p\n" + strings.Repeat("// line\n", maxProductionGoFileLines-1) + "// final line without newline")
		gotNoNL := checkProdFileLineLimit("oversized_no_nl.go", overNoTrailingNewline, maxProductionGoFileLines)
		if len(gotNoNL) != 1 || !strings.Contains(gotNoNL[0], "501") {
			t.Fatalf("expected 501-line file without trailing newline to fail, got %v", gotNoNL)
		}
	})

	t.Run("Rule8_NoRootGoFiles", func(t *testing.T) {
		if got := checkNoRootGoFiles([]string{"anansi/engine.go", "ext/redis/frontier.go"}); len(got) != 0 {
			t.Fatalf("expected clean layout to pass, got %v", got)
		}
		got := checkNoRootGoFiles([]string{"stray.go", "anansi/engine.go"})
		if len(got) != 1 || !strings.Contains(got[0], "stray.go") {
			t.Fatalf("expected Rule 8 to flag stray.go at root, got %v", got)
		}
	})
}
