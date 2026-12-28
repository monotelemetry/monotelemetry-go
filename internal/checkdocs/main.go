package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/build"
	"go/doc"
	"go/parser"
	"go/token"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

func packages() []*doc.Package {
	cmd := exec.Command("go", "list", "-mod=readonly", "-buildvcs=false", "-json", "./...")
	cmd.Stderr = os.Stderr
	output, err := cmd.Output()
	if err != nil {
		log.Fatal(err)
	}
	decoder := json.NewDecoder(bytes.NewReader(output))
	var result []*doc.Package
	for decoder.More() {
		var pkg build.Package
		if err := decoder.Decode(&pkg); err != nil {
			log.Fatal(err)
		}
		if pkg.IsCommand() {
			continue
		}
		set := token.NewFileSet()
		var files []*ast.File
		for _, name := range append(pkg.GoFiles, pkg.XTestGoFiles...) {
			f, err := parser.ParseFile(set, filepath.Join(pkg.Dir, name), nil, parser.ParseComments)
			if err != nil {
				log.Fatal(err)
			}
			files = append(files, f)
		}
		api, err := doc.NewFromFiles(set, files, pkg.ImportPath)
		if err != nil {
			log.Fatal(err)
		}
		result = append(result, api)
	}
	return result
}

func main() {
	failed := false
	count := 0
	check := func(name, description string) {
		if description == "" {
			fmt.Printf("%s needs documentation\n", name)
			failed = true
		}
	}
	example := func(name string, examples []*doc.Example, suffix string) {
		count++
		for _, ex := range examples {
			if suffix != "" && !strings.EqualFold(ex.Suffix, suffix) {
				continue
			}
			if body, ok := ex.Code.(*ast.BlockStmt); !ok || len(body.List) > 0 {
				return
			}
		}
		fmt.Printf("%s needs a linked external example\n", name)
		failed = true
	}

	apis := packages()
	aliases := map[string][]*doc.Example{}
	for _, api := range apis {
		if strings.Contains(api.ImportPath, "/internal/") {
			continue
		}
		prefix := api.ImportPath + "."
		check(api.ImportPath, api.Doc)
		for _, v := range append(api.Consts, api.Vars...) {
			check(prefix+strings.Join(v.Names, ", "), v.Doc)
		}
		functions := api.Funcs
		for _, t := range api.Types {
			check(prefix+t.Name, t.Doc)
			functions = append(functions, t.Funcs...)
			for _, fn := range t.Methods {
				name := prefix + t.Name + "." + fn.Name
				check(name, fn.Doc)
				example(name, fn.Examples, "")
			}
			for _, decl := range t.Decl.Specs {
				spec := decl.(*ast.TypeSpec)
				switch typ := spec.Type.(type) {
				case *ast.SelectorExpr:
					if pkg, ok := typ.X.(*ast.Ident); ok && spec.Assign.IsValid() {
						target := pkg.Name + "." + typ.Sel.Name
						aliases[target] = append(aliases[target], t.Examples...)
					}
				case *ast.InterfaceType:
					for _, method := range typ.Methods.List {
						for _, id := range method.Names {
							if !id.IsExported() {
								continue
							}
							name := prefix + t.Name + "." + id.Name
							check(name, method.Doc.Text())
							example(name, t.Examples, id.Name)
						}
					}
				case *ast.StructType:
					for _, field := range typ.Fields.List {
						for _, id := range field.Names {
							if id.IsExported() {
								check(prefix+t.Name+"."+id.Name, field.Doc.Text()+field.Comment.Text())
							}
						}
					}
				}
			}
		}
		for _, fn := range functions {
			check(prefix+fn.Name, fn.Doc)
			example(prefix+fn.Name, fn.Examples, "")
		}
	}
	for _, api := range apis {
		if !strings.Contains(api.ImportPath, "/internal/") {
			continue
		}
		for _, t := range api.Types {
			target := api.Name + "." + t.Name
			examples, ok := aliases[target]
			if !ok {
				continue
			}
			for _, method := range t.Methods {
				name := target + "." + method.Name
				check(name, method.Doc)
				example(name, examples, method.Name)
			}
		}
	}
	if failed {
		os.Exit(1)
	}
	fmt.Printf("Checked documentation and examples for %d public functions and methods.\n", count)
}
