package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// checkShows returns one message for each name of a package outside of its rule's
// shows that an exported declaration of p has. names are the names of the packages
// that aren't the last part of their path.
//
// An import says only what the code of a package uses. A type alias, a field or a
// result hands a type of a lower layer on to those above, and they never import
// it. This looks at the declarations: types with their exported fields, embedded
// types and exported methods, functions, and variables and constants with what
// they begin as. Where one names something of its own package that isn't exported,
// that is looked at too.
//
// It reads the text and doesn't work out types. So it can't see a value of a lower
// type behind an interface or any, or the type of a value that a function from
// outside the package returned.
func checkShows(p pkg, names map[string]string) ([]string, error) {
	from, ok := relative(p.path)
	if !ok {
		return nil, nil
	}
	i := slices.IndexFunc(rules, func(r rule) bool { return matchAny(r.pkgs, from) })
	if i < 0 || rules[i].shows == nil {
		return nil, nil
	}
	return showsOf(p, from, rules[i], names)
}

func showsOf(p pkg, from string, r rule, names map[string]string) ([]string, error) {
	s := &shown{decls: map[string]local{}, methods: map[string][]local{}, done: map[string]bool{}}
	var exported []string
	var broken []string
	fset := token.NewFileSet()
	for _, name := range p.files {
		f, err := parser.ParseFile(fset, filepath.Join(p.dir, name), nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", from, err)
		}
		imports, unclear := importsOf(f, names)
		for _, imp := range unclear {
			broken = append(broken, fmt.Sprintf("%s (%s) imports %s in %s: give it a name, or what the package shows can't be checked", from, r.layer, imp, name))
		}
		exported = append(exported, s.collect(f, imports)...)
	}

	slices.Sort(exported)
	excepted := map[string]bool{}
	for _, name := range slices.Compact(exported) {
		s.found = nil
		clear(s.done)
		s.name(name)
		slices.Sort(s.found)
		for _, sel := range slices.Compact(s.found) {
			imp, what, _ := strings.Cut(sel, " ")
			if matchAny(r.shows, imp) {
				continue
			}
			if slices.Contains(r.except, name) {
				excepted[name] = true
				continue
			}
			broken = append(broken, fmt.Sprintf("%s (%s) shows %s.%s in %s: it may show only %s",
				from, r.layer, imp, what, name, strings.Join(r.shows, ", ")))
		}
	}
	for _, name := range r.except {
		if !excepted[name] {
			broken = append(broken, fmt.Sprintf("%s (%s) has an exception for %s, which needs none", from, r.layer, name))
		}
	}
	return broken, nil
}

// importsOf returns the packages of botcore that a file imports, by their names
// in the file, and those whose name there isn't known.
func importsOf(f *ast.File, names map[string]string) (imports map[string]string, unclear []string) {
	imports = map[string]string{}
	for _, spec := range f.Imports {
		full, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			continue // the parser has refused it
		}
		imp, ok := relative(full)
		if !ok {
			continue
		}
		name := path.Base(imp)
		if known, ok := names[full]; ok {
			name = known
		} else if spec.Name == nil && isVersion(name) {
			unclear = append(unclear, imp)
			continue
		}
		if spec.Name != nil {
			name = spec.Name.Name
		}
		switch name {
		case ".":
			unclear = append(unclear, imp)
		case "_":
		default:
			imports[name] = imp
		}
	}
	return imports, unclear
}

// isVersion reports whether the last part of a path is one like v1, which is never
// the name of the package.
func isVersion(name string) bool {
	digits, ok := strings.CutPrefix(name, "v")
	_, err := strconv.Atoi(digits)
	return ok && err == nil
}

// shown finds what the declarations of a package name.
type shown struct {
	decls   map[string]local   // what is declared at the top, by name
	methods map[string][]local // the exported ones of types that aren't, by type
	done    map[string]bool    // names that were followed
	found   []string           // "package name", in the order found
}

// local is a part of a declaration, with the imports of its file.
type local struct {
	imports map[string]string
	nodes   []ast.Node
}

// collect adds the declarations of a file, and returns the exported names. A
// method is "Type.Method".
func (s *shown) collect(f *ast.File, imports map[string]string) (exported []string) {
	add := func(id *ast.Ident, nodes ...ast.Node) {
		s.decls[id.Name] = local{imports, nodes}
		if id.IsExported() {
			exported = append(exported, id.Name)
		}
	}
	for _, d := range f.Decls {
		switch d := d.(type) {
		case *ast.FuncDecl:
			if d.Recv == nil {
				add(d.Name, d.Type)
			} else if d.Name.IsExported() {
				of, l := receiver(d.Recv.List[0].Type), local{imports, []ast.Node{d.Type}}
				if !ast.IsExported(of) {
					s.methods[of] = append(s.methods[of], l)
					continue
				}
				name := of + "." + d.Name.Name
				s.decls[name] = l
				exported = append(exported, name)
			}
		case *ast.GenDecl:
			var last *ast.ValueSpec // the constant whose type and values are repeated
			for _, spec := range d.Specs {
				switch spec := spec.(type) {
				case *ast.TypeSpec:
					nodes := []ast.Node{spec.Type}
					if spec.TypeParams != nil {
						nodes = append(nodes, spec.TypeParams)
					}
					add(spec.Name, nodes...)
				case *ast.ValueSpec:
					from := spec
					if d.Tok == token.CONST && len(spec.Values) == 0 && last != nil {
						from = last
					}
					last = from
					for i, id := range spec.Names {
						var nodes []ast.Node
						if from.Type != nil {
							nodes = append(nodes, from.Type)
						}
						if len(from.Values) == len(spec.Names) {
							nodes = append(nodes, from.Values[i])
						} else {
							for _, v := range from.Values { // one call that returns them all
								nodes = append(nodes, v)
							}
						}
						add(id, nodes...)
					}
				}
			}
		}
	}
	return exported
}

// receiver returns the name of the type that a method belongs to.
func receiver(e ast.Expr) string {
	for {
		switch t := e.(type) {
		case *ast.StarExpr:
			e = t.X
		case *ast.ParenExpr:
			e = t.X
		case *ast.IndexExpr:
			e = t.X
		case *ast.IndexListExpr:
			e = t.X
		case *ast.Ident:
			return t.Name
		default:
			return ""
		}
	}
}

// name looks at what is declared under a name of the package.
func (s *shown) name(name string) {
	if s.done[name] {
		return
	}
	s.done[name] = true
	for _, l := range append([]local{s.decls[name]}, s.methods[name]...) {
		for _, n := range l.nodes {
			s.walk(n, l.imports)
		}
	}
}

func (s *shown) walk(n ast.Node, imports map[string]string) {
	ast.Inspect(n, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.SelectorExpr:
			id, ok := n.X.(*ast.Ident)
			if !ok {
				return true
			}
			if imp, ok := imports[id.Name]; ok {
				s.found = append(s.found, imp+" "+n.Sel.Name)
			} else {
				s.follow(id)
			}
			return false
		case *ast.StructType:
			for _, f := range n.Fields.List {
				// What is embedded shows its fields and methods, whatever its name.
				if len(f.Names) == 0 || slices.ContainsFunc(f.Names, (*ast.Ident).IsExported) {
					s.walk(f.Type, imports)
				}
			}
			return false
		case *ast.InterfaceType:
			for _, f := range n.Methods.List {
				if len(f.Names) == 0 || f.Names[0].IsExported() {
					s.walk(f.Type, imports)
				}
			}
			return false
		case *ast.Field: // the names of parameters are nobody's business
			s.walk(n.Type, imports)
			return false
		case *ast.KeyValueExpr: // a key can be the name of a field
			s.walk(n.Value, imports)
			return false
		case *ast.FuncLit:
			s.walk(n.Type, imports)
			return false
		case *ast.Ident:
			s.follow(n)
		}
		return true
	})
}

// follow looks at what an exported declaration shows of its own package under a
// name that isn't exported. Those that are have a message of their own.
func (s *shown) follow(id *ast.Ident) {
	if _, ok := s.decls[id.Name]; ok && !id.IsExported() {
		s.name(id.Name)
	}
}
