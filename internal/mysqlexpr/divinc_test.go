package mysqlexpr

import "testing"

// #193: a correct dump whose / column was stored under a non-default
// div_precision_increment is still refused, but the error names the
// increments that fit instead of only blaming the dump.
func TestExampleIncrement(t *testing.T) {
	for _, c := range []struct {
		in   []int
		want int
	}{{[]int{0, 28, 29, 30}, 28}, {[]int{0, 1, 2, 3}, 1}, {[]int{0}, 0}, {[]int{5, 9}, 5}, {[]int{0, 12}, 12}, {nil, 0}} {
		if got := exampleIncrement(c.in); got != c.want {
			t.Errorf("exampleIncrement(%v) = %d, want %d", c.in, got, c.want)
		}
	}
}

func TestIntRanges(t *testing.T) {
	if got := intRanges([]int{0, 1, 2, 3, 5, 8, 9, 10}); got != "0-3, 5, 8-10" {
		t.Fatal(got)
	}
}
