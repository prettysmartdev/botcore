package schema

// First is the version of the first migration.
const First = first

// Applied is what brings an empty database to a version, as builds of that version had
// it.
func Applied(database string, version int) ([]string, error) {
	all, err := migrations(database, 0, false)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, m := range all[:version-first+1] {
		out = append(out, m.sql)
	}
	return out, nil
}
