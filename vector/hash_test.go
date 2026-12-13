package vector

import "testing"

func TestHashTextNodeByteLengthVectors(t *testing.T) {
	cases := []struct {
		fields []string
		doc    map[string]any
		want   string
	}{
		{[]string{"title", "summary"}, map[string]any{"title": "abc", "summary": nil}, "969c6eb44fe40e5422c7f11ebec534c2fcc4466dce6d631165c964ba2e9d7e70"},
		{[]string{"é", "😀"}, map[string]any{"é": "x", "😀": "y"}, "b726b33f14ba5d632b8bd0b96a7af002ef997ed000bde7418b09f1a13f1c5113"},
		{[]string{"\uE000", "😀"}, map[string]any{"\uE000": "a", "😀": "b"}, "0769c45fe057d4844d4bdab5d683d6c186185606fbfe230164fb7c6f8c2f1b32"},
	}
	for _, tc := range cases {
		if got := HashText(tc.fields, tc.doc); got != tc.want {
			t.Fatalf("HashText(%v)=%s want %s", tc.fields, got, tc.want)
		}
	}
}
