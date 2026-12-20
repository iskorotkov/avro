package avro

import "fmt"

// DAGSchema builds records Lk with two fields of type L(k-1) over a leaf field,
// so a traversal that does not stop or memoize visits 2^levels nodes.
func DAGSchema(levels int, leaf string) string {
	schema := `{"type":"record","name":"L0","fields":[{"name":"v","type":` + leaf + `}]}`
	for k := 1; k <= levels; k++ {
		schema = fmt.Sprintf(`{"type":"record","name":"L%d","fields":[{"name":"a","type":%s},{"name":"b","type":"L%d"}]}`, k, schema, k-1)
	}
	return schema
}
