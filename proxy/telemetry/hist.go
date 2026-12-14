// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package telemetry

import "math"

// Log-bucket histogram: bucket i (i >= 1) covers (histMinNs*histStep^(i-1), histMinNs*histStep^i]; bucket 0 is everything
// up to histMinNs. 120 buckets of 12% cover 100 microseconds to about 72 seconds, so a percentile is accurate to about 6%.
const (
	nBuckets  = 120
	histMinNs = 100_000
	histStep  = 1.12
)

var invLogStep = 1 / math.Log(histStep)

func bucketOf(ns int64) int {
	if ns <= histMinNs {
		return 0
	}
	i := int(math.Log(float64(ns)/histMinNs)*invLogStep) + 1
	if i >= nBuckets {
		i = nBuckets - 1
	}
	return i
}

// bucketUpperNs is the upper bound of bucket i in nanoseconds.
func bucketUpperNs(i int) float64 {
	if i <= 0 {
		return histMinNs
	}
	return histMinNs * math.Pow(histStep, float64(i))
}

// quantileMs returns the q quantile (0..1) of the counts, in milliseconds, as the upper bound of the bucket it falls in.
func quantileMs(h *[nBuckets]uint64, q float64) float64 {
	var total uint64
	for _, c := range h {
		total += c
	}
	if total == 0 {
		return 0
	}
	target := uint64(math.Ceil(q * float64(total)))
	if target < 1 {
		target = 1
	}
	var cum uint64
	for i, c := range h {
		cum += c
		if cum >= target {
			return bucketUpperNs(i) / 1e6
		}
	}
	return bucketUpperNs(nBuckets-1) / 1e6
}

func histCount(h *[nBuckets]uint64) uint64 {
	var total uint64
	for _, c := range h {
		total += c
	}
	return total
}
