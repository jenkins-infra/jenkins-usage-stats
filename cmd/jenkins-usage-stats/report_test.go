package main

import "testing"

func TestDecimalIntValue(t *testing.T) {
	for input, want := range map[string]int{"8": 8, "08": 8, "09": 9, "010": 10, "2026": 2026} {
		var v decimalIntValue
		if err := v.Set(input); err != nil {
			t.Fatalf("Set(%q) error: %v", input, err)
		}
		if int(v) != want {
			t.Errorf("Set(%q) = %d, want %d", input, v, want)
		}
	}
}
