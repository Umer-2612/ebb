package drain

import (
	"math"
	"reflect"
	"testing"
	"time"
)

func TestHeadroom(t *testing.T) {
	tests := []struct {
		name      string
		maxPerPod int
		conns     []int
		want      int
	}{
		{"no cap", 0, []int{5}, Unlimited},
		{"negative cap", -3, []int{5}, Unlimited},
		{"no new pods", 100, nil, 0},
		{"sums free slots", 100, []int{10, 40}, 150},
		{"full pods contribute nothing", 100, []int{120, 90}, 10},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Headroom(tt.maxPerPod, tt.conns); got != tt.want {
				t.Fatalf("Headroom() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestPlan(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	later := now.Add(time.Minute)
	sooner := now.Add(10 * time.Second)

	tests := []struct {
		name     string
		budget   int
		headroom int
		pods     []Pod
		want     []Batch
	}{
		{
			name:     "empty input",
			budget:   10,
			headroom: Unlimited,
			want:     []Batch{},
		},
		{
			name:     "fewest connections first when nothing is terminating",
			budget:   5,
			headroom: Unlimited,
			pods: []Pod{
				{Name: "a", Connections: 10, Deadline: later},
				{Name: "b", Connections: 3, Deadline: later},
			},
			want: []Batch{{"b", 3}, {"a", 2}},
		},
		{
			name:     "terminating pods go first, earliest deadline first",
			budget:   4,
			headroom: Unlimited,
			pods: []Pod{
				{Name: "idle", Connections: 1, Deadline: later},
				{Name: "t-late", Connections: 3, Terminating: true, Deadline: later},
				{Name: "t-soon", Connections: 3, Terminating: true, Deadline: sooner},
			},
			want: []Batch{{"t-soon", 3}, {"t-late", 1}},
		},
		{
			name:     "noticed pods share the front with terminating pods by deadline",
			budget:   5,
			headroom: Unlimited,
			pods: []Pod{
				{Name: "idle", Connections: 1, Deadline: later},
				{Name: "t-late", Connections: 3, Terminating: true, Deadline: later},
				{Name: "n-soon", Connections: 3, Noticed: true, Deadline: sooner},
			},
			want: []Batch{{"n-soon", 3}, {"t-late", 2}},
		},
		{
			name:     "headroom caps the budget",
			budget:   50,
			headroom: 2,
			pods:     []Pod{{Name: "a", Connections: 10, Deadline: later}},
			want:     []Batch{{"a", 2}},
		},
		{
			name:     "expired pods are closed in full even with no budget",
			budget:   0,
			headroom: 0,
			pods: []Pod{
				{Name: "expired", Connections: 40, Deadline: now},
				{Name: "fine", Connections: 5, Deadline: later},
			},
			want: []Batch{{"expired", 40}},
		},
		{
			name:     "pods with no connections are skipped",
			budget:   10,
			headroom: Unlimited,
			pods:     []Pod{{Name: "empty", Connections: 0}, {Name: "a", Connections: 1}},
			want:     []Batch{{"a", 1}},
		},
		{
			name:     "ties broken by name for stable output",
			budget:   2,
			headroom: Unlimited,
			pods:     []Pod{{Name: "b", Connections: 1}, {Name: "a", Connections: 1}},
			want:     []Batch{{"a", 1}, {"b", 1}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			input := append([]Pod(nil), tt.pods...)
			got := Plan(now, tt.budget, tt.headroom, tt.pods)
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("Plan() = %v, want %v", got, tt.want)
			}
			if !reflect.DeepEqual(input, tt.pods) {
				t.Fatalf("Plan() mutated its input")
			}
		})
	}
}

func TestDeletionCost(t *testing.T) {
	tests := []struct {
		in   int
		want int32
	}{
		{-1, 0}, {0, 0}, {42, 42}, {math.MaxInt32 + 10, math.MaxInt32},
	}
	for _, tt := range tests {
		if got := DeletionCost(tt.in); got != tt.want {
			t.Errorf("DeletionCost(%d) = %d, want %d", tt.in, got, tt.want)
		}
	}
}
