package avro

var probeLayout int

//go:noinline
func aaaLayout(a, b int) int {
	for i := range a {
		b = b*31 + i ^ a
		if b&7 == 3 {
			b += a / 3
		}
	}
	return b
}

func init() { probeLayout = aaaLayout(3, 5) }
