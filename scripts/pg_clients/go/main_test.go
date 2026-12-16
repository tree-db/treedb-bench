package main

import "testing"

type fakeRows int

func (r *fakeRows) Next() bool            { *r--; return *r >= 0 }
func (r *fakeRows) Scan(dst ...any) error { *dst[0].(*string) = "committed"; return nil }
func (r *fakeRows) Err() error            { return nil }

func TestExactlyOne(t *testing.T) {
	for n := 0; n <= 2; n++ {
		rows := fakeRows(n)
		value, err := exactlyOne(&rows)
		if (err == nil) != (n == 1) || err == nil && value != "committed" {
			t.Fatalf("rows=%d got %q, %v", n, value, err)
		}
	}
}
