package file

import (
	"sort"
	"sync"
)

// Snapshot each value once. Comparing a live counter can change the order
// in the middle of a sort and copying a Flow also copies its mutex.
func sortClientByKey(m *sync.Map, sortKey, order string) []int {
	type pair struct {
		id    int
		value int64
	}
	var values []pair
	m.Range(func(key, value interface{}) bool {
		flow := value.(*Client).Flow.Snapshot()
		p := pair{id: key.(int)}
		switch sortKey {
		case "InletFlow":
			p.value = flow.InletFlow
		case "ExportFlow":
			p.value = flow.ExportFlow
		case "FlowLimit":
			p.value = flow.FlowLimit
		}
		values = append(values, p)
		return true
	})
	sort.Slice(values, func(i, j int) bool {
		a, b := values[i], values[j]
		if a.value == b.value {
			return a.id < b.id
		}
		if order == "desc" {
			return a.value < b.value
		}
		return a.value > b.value
	})
	keys := make([]int, len(values))
	for i, p := range values {
		keys[i] = p.id
	}
	return keys
}
