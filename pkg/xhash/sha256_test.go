package xhash

import (
	"strings"
	"testing"
)

func TestHash_KnownVectors(t *testing.T) {
	cases := []struct {
		input string
		want  string
	}{
		{"", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"},
		{"hello", "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"},
	}
	for _, tc := range cases {
		got := Hash(tc.input)
		if got != tc.want {
			t.Errorf("Hash(%q) = %q; want %q", tc.input, got, tc.want)
		}
	}
}

func TestHash_Length(t *testing.T) {
	inputs := []string{"", "a", "hello world", strings.Repeat("x", 1000)}
	for _, input := range inputs {
		got := Hash(input)
		if len(got) != 64 {
			t.Errorf("Hash(%q) length = %d; want 64", input, len(got))
		}
	}
}

func TestHash_Deterministic(t *testing.T) {
	for i := 0; i < 10; i++ {
		if Hash("test") != Hash("test") {
			t.Fatal("Hash is not deterministic")
		}
	}
}

func TestHash_UniqueOutputs(t *testing.T) {
	if Hash("foo") == Hash("bar") {
		t.Error("distinct inputs produced the same hash")
	}
}
