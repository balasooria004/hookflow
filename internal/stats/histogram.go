// Package stats holds the fixed latency histogram shared by the delivery
// engine (which records into it) and the analytics API (which reads it).
//
// Latencies are counted into fixed buckets instead of being stored
// individually, so percentiles over any time range are computed from a
// handful of counters per hour rather than by scanning attempt history.
package stats

import "math"

// LatencyBoundsMS are the inclusive upper bounds (milliseconds) of the
// histogram buckets. A final, unbounded bucket follows the last bound.
var LatencyBoundsMS = []float64{10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000}

// NumBuckets is the number of histogram buckets (bounded + overflow).
var NumBuckets = len(LatencyBoundsMS) + 1

// BucketIndex returns the 0-based bucket for a latency in milliseconds.
func BucketIndex(ms int64) int {
	for i, b := range LatencyBoundsMS {
		if float64(ms) <= b {
			return i
		}
	}
	return len(LatencyBoundsMS)
}

// Percentile estimates the q-quantile (0 < q ≤ 1) in milliseconds from bucket
// counts, interpolating linearly inside the bucket that contains the rank.
// The estimate's error is bounded by the width of that bucket. For the
// overflow bucket the last bound is returned (a lower bound on the true
// value). It returns 0 when there are no observations.
func Percentile(counts []int64, q float64) float64 {
	var total int64
	for _, c := range counts {
		total += c
	}
	if total == 0 || q <= 0 {
		return 0
	}
	rank := q * float64(total)
	var cum float64
	for i, c := range counts {
		if c == 0 {
			continue
		}
		prev := cum
		cum += float64(c)
		if cum >= rank {
			if i >= len(LatencyBoundsMS) {
				return LatencyBoundsMS[len(LatencyBoundsMS)-1]
			}
			lower := 0.0
			if i > 0 {
				lower = LatencyBoundsMS[i-1]
			}
			upper := LatencyBoundsMS[i]
			v := lower + (upper-lower)*(rank-prev)/float64(c)
			return math.Round(v*10) / 10
		}
	}
	return LatencyBoundsMS[len(LatencyBoundsMS)-1]
}
