package brokers

import (
	"slices"
	"testing"
)

func TestGetNamespaces(t *testing.T) {
	namespaces := getNamespaces("kafka", []string{" apps ", " ", "kafka", "payments", "apps", " kafka "})
	if want := []string{"kafka", "apps", "payments"}; !slices.Equal(namespaces, want) {
		t.Fatalf("getNamespaces = %v, want %v", namespaces, want)
	}
}
