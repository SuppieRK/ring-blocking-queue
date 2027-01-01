package io.github.suppierk.concurrent;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.concurrent.atomic.LongAdder;

// The time that jobs spent in the queue, from just before the insertion to the start of the job.
final class Delays {
  private final LongAdder[] buckets;
  private final LongAccumulator recent;
  private final AtomicLong longest;
  private final AtomicLong rounds;

  Delays() {
    this.buckets = new LongAdder[Long.SIZE];
    this.recent = new LongAccumulator(Long::max, 0);
    this.longest = new AtomicLong();
    this.rounds = new AtomicLong();
    Arrays.setAll(buckets, i -> new LongAdder());
  }

  void record(long nanos) {
    buckets[Long.SIZE - 1 - Long.numberOfLeadingZeros(Math.max(1, nanos))].increment();
    recent.accumulate(nanos);
  }

  // Call this only after all jobs of the phase have finished.
  long endPhase(long phaseRounds) {
    rounds.addAndGet(phaseRounds);
    long nanos = recent.getThenReset();
    longest.accumulateAndGet(nanos, Math::max);
    return nanos;
  }

  String describe() {
    long count = 0;
    for (LongAdder bucket : buckets) {
      count += bucket.sum();
    }
    return "rounds=%d jobs=%d p50<%s p99<%s p99.99<%s max=%s"
        .formatted(
            rounds.get(),
            count,
            time(limit(count, 0.5)),
            time(limit(count, 0.99)),
            time(limit(count, 0.9999)),
            time(longest.get()));
  }

  // Buckets double in size, so the result is at most twice the actual value.
  private long limit(long count, double share) {
    long wanted = (long) Math.ceil(count * share);
    long seen = 0;
    for (int i = 0; i < buckets.length - 1; i++) {
      seen += buckets[i].sum();
      if (seen >= wanted) {
        return 2L << i;
      }
    }
    return Long.MAX_VALUE;
  }

  static String time(long nanos) {
    return nanos < 1_000_000 ? "%.1fus".formatted(nanos / 1e3) : "%.1fms".formatted(nanos / 1e6);
  }
}
