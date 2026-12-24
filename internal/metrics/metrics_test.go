package metrics

import "testing"

func TestRegistriesAreIndependent(t *testing.T) {
	for range 2 {
		families, err := NewRegistry().Gather()
		if err != nil || len(families) == 0 {
			t.Fatalf("got %d families, %v", len(families), err)
		}
	}
}
