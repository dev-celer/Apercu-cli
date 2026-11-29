package shadow

import (
	"strconv"
	"unicode/utf8"

	"apercu-cli/helper"
)

// choose is the server's ChooseConstraintName, or ChooseRelationName for a constraint backed by an index, whose name
// also has to be free among the schema's relations.
func (sh *Shadow) choose(s Scope, table helper.FullRelationName, addition, label string, relation bool) string {
	constraints := s.State.ConstraintNamesInSchema(table.Schema)
	return chooseName(table.Table, addition, label, func(name string) bool {
		return constraints[name] || (relation && s.State.Holds(helper.FullRelationName{Schema: table.Schema, Table: name}))
	})
}

// chooseName is the numbering of the server's ChooseRelationName: table_addition_label, the label numbered until the
// name is not taken.
func chooseName(table, addition, label string, taken func(string) bool) string {
	name := objectName(table, addition, label)
	for pass := 1; taken(name); pass++ {
		name = objectName(table, addition, label+strconv.Itoa(pass))
	}
	return name
}

// numbered is <name>_<n> with the first number no constraint of the schema holds.
func (sh *Shadow) numbered(s Scope, schema, name string) string {
	taken := s.State.ConstraintNamesInSchema(schema)
	for pass := 1; ; pass++ {
		if candidate := objectName(name, "", strconv.Itoa(pass)); !taken[candidate] {
			return candidate
		}
	}
}

// nameParts is what the server builds the generated name of a constraint of this shape from.
func nameParts(constraint held) (label, addition string) {
	switch constraint.Kind {
	case "p":
		return "pkey", ""
	case "u":
		return "key", nameAddition(constraint.Columns)
	case "x":
		return "excl", nameAddition(constraint.Columns)
	case "f":
		return "fkey", nameAddition(constraint.Columns)
	case "n":
		return "not_null", nameAddition(constraint.Columns)
	}
	return "check", ""
}

// nameAddition is the server's ChooseIndexNameAddition: the columns joined by underscores, stopping once the name is
// certain to be cut anyway.
func nameAddition(columns []string) string {
	const maxName = 64
	out := ""
	for _, column := range columns {
		if out != "" {
			out += "_"
		}
		out += column
		if len(out) >= maxName {
			break
		}
	}
	return out
}

// objectName is the server's makeObjectName: name1_name2_label, the longer of name1 and name2 shortened one byte
// at a time until the whole fits in an identifier.
func objectName(name1, name2, label string) string {
	const maxIdentifier = 63
	overhead := len(label) + 1
	if name2 != "" {
		overhead++
	}
	n1, n2 := len(name1), len(name2)
	for n1+n2 > maxIdentifier-overhead {
		if n1 > n2 {
			n1--
		} else {
			n2--
		}
	}
	out := clip(name1, n1)
	if name2 != "" {
		out += "_" + clip(name2, n2)
	}
	return out + "_" + label
}

// clip cuts a name to at most n bytes without splitting a character, as pg_mbcliplen does.
func clip(name string, n int) string {
	for n > 0 && n < len(name) && !utf8.RuneStart(name[n]) {
		n--
	}
	return name[:n]
}
