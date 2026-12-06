package stats

import "testing"

func TestBucketIndex(t *testing.T) {
	cases := map[int64]int{0: 0, 10: 0, 11: 1, 25: 1, 99: 3, 100: 3, 101: 4, 10000: 9, 10001: 10, 999999: 10}
	for ms, want := range cases {
		if got := BucketIndex(ms); got != want {
			t.Errorf("BucketIndex(%d) = %d, want %d", ms, got, want)
		}
	}
	if NumBuckets != 11 {
		t.Fatalf("NumBuckets = %d", NumBuckets)
	}
}

func TestPercentile(t *testing.T) {
	counts := make([]int64, NumBuckets)
	if Percentile(counts, 0.95) != 0 {
		t.Fatal("empty histogram must give 0")
	}
	// 100 observations: 90 in (25,50], 10 in (250,500].
	counts[2], counts[5] = 90, 10
	if p50 := Percentile(counts, 0.5); p50 < 25 || p50 > 50 {
		t.Fatalf("p50 = %v, want within (25,50]", p50)
	}
	// rank 95 → 5th of 10 in the (250,500] bucket → 250 + 250*0.5 = 375.
	if p95 := Percentile(counts, 0.95); p95 != 375 {
		t.Fatalf("p95 = %v, want 375", p95)
	}
	if p100 := Percentile(counts, 1); p100 != 500 {
		t.Fatalf("p100 = %v, want 500", p100)
	}
	over := make([]int64, NumBuckets)
	over[NumBuckets-1] = 5
	if v := Percentile(over, 0.95); v != 10000 {
		t.Fatalf("overflow bucket p95 = %v, want the 10000ms lower bound", v)
	}
}
