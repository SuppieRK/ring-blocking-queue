package io.github.suppierk.concurrent;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import javax.tools.ToolProvider;

// Shows that the soak test notices errors. Each fault is a small change to a temporary copy of the
// queue. A child JVM runs the soak test with that copy and must fail with one of the named checks.
final class SoakFaults {
  private static final int PARALLEL = 4;

  // Replaces a text that must occur exactly once.
  private record Edit(String from, String to) {
    String apply(String source) {
      int index = source.indexOf(from);
      if (index < 0 || source.indexOf(from, index + 1) >= 0) {
        throw new IllegalStateException("Expected exactly one occurrence of: " + from);
      }

      return source.replace(from, to);
    }
  }

  private record Fault(String name, List<String> detectedBy, Edit... edits) {}

  private static final String INSERT = "    Ring<E> ring = produced.get();\n    while (!ring.offer";
  private static final String RANDOM = "java.util.concurrent.ThreadLocalRandom.current()";

  private SoakFaults() {}

  private static List<Fault> faults() {
    var faults = new ArrayList<Fault>();
    faults.add(
        new Fault(
            "no-chain",
            List.of("STALL"),
            new Edit("    if (!isEmpty()) {\n      wakeConsumer();\n    }\n", "")));
    faults.add(
        new Fault(
            "no-recheck",
            List.of("STALL"),
            new Edit(
                "      sleepers.add(self);\n      E item = poll();\n",
                "      sleepers.add(self);\n      E item = null;\n")));
    faults.add(
        new Fault(
            "skipped-wake-up",
            List.of("STALL"),
            new Edit(
                "    wakeConsumer();\n  }\n\n  /**\n   * Installs",
                "    if ("
                    + RANDOM
                    + ".nextInt(1_000) != 0) {\n      wakeConsumer();\n    }\n  }\n\n"
                    + "  /**\n   * Installs")));
    faults.add(
        new Fault(
            "kept-selection",
            List.of("LEAKED_SELECTION", "STALL"),
            new Edit("      giveBack(caller);\n", "")));
    faults.add(
        new Fault(
            "stale-sleepers",
            List.of("SLEEPER_LIST"),
            new Edit("      sleepers.remove(self);\n", "")));
    faults.add(
        new Fault("lost-job", List.of("LOST_JOB"), insertion("if (%s) {\n      return;\n    }\n")));
    faults.add(
        new Fault(
            "duplicate-job",
            List.of("DUPLICATE_JOB"),
            insertion("if (%s) {\n      produced.get().offer(item);\n    }\n")));
    faults.add(
        new Fault(
            "overtaken-job",
            List.of("ORDER"),
            insertion(
                "if (%s && !Thread.currentThread().isVirtual()) {\n"
                    + "      Thread.startVirtualThread(() -> insert(item));\n"
                    + "      return;\n    }\n")));
    faults.add(
        new Fault(
            "early-follow",
            List.of("LOST_JOB"),
            new Edit("ring.head() == ring.tail() && consumed.", "consumed."),
            // The race is a few instructions wide. A rare delay makes it likely within seconds.
            new Edit(
                "    Ring<E> next = ring.next.get();\n    if (next == null) {\n      return false;",
                "    if ("
                    + RANDOM
                    + ".nextInt(100) == 0) {\n      LockSupport.parkNanos(100_000);\n    }\n"
                    + "    Ring<E> next = ring.next.get();\n    if (next == null) {\n"
                    + "      return false;")));
    faults.add(
        new Fault(
            "no-shrink",
            List.of("NO_SHRINK"),
            new Edit("if (ring.capacity() <= minimum) {", "if (ring.capacity() > 0) {")));
    faults.add(
        new Fault(
            "memory-leak",
            List.of("HEAP"),
            new Edit(
                "  private static final int RETRIES = 2;\n",
                "  private static final int RETRIES = 2;\n"
                    + "  static final ConcurrentLinkedQueue<Object> KEPT ="
                    + " new ConcurrentLinkedQueue<>();\n"),
            insertion("if (%s) {\n      KEPT.add(new byte[10_000]);\n    }\n", 1_000)));
    faults.add(
        new Fault(
            "busy-wait",
            List.of("IDLE_CPU"),
            new Edit(
                "LockSupport.parkNanos(this, Math.min(remaining, untilShrink));",
                "Thread.yield();")));
    return faults;
  }

  private static Edit insertion(String code) {
    return insertion(code, 100_000);
  }

  // Runs the code for one insertion in so many.
  private static Edit insertion(String code, int rarity) {
    String condition = RANDOM + ".nextInt(" + rarity + ") == 0";
    return new Edit(INSERT, "    " + code.formatted(condition) + "\n" + INSERT);
  }

  // The first argument is the source of the queue, the second a directory. Names can follow.
  public static void main(String[] args) throws Exception {
    final String source = Files.readString(Path.of(args[0])).replace("\r\n", "\n");
    final Path output = Path.of(args[1]).toAbsolutePath();
    final List<String> names = List.of(args).subList(2, args.length);

    var runs = new ArrayList<Callable<Boolean>>();
    for (Fault fault : faults()) {
      if (names.isEmpty() || names.contains(fault.name)) {
        runs.add(() -> isDetected(fault, source, output.resolve(fault.name)));
      }
    }

    boolean detected = true;

    try (var executor = Executors.newFixedThreadPool(PARALLEL)) {
      for (var result : executor.invokeAll(runs)) {
        detected &= result.get();
      }
    }

    System.exit(detected ? 0 : 1);
  }

  private static boolean isDetected(Fault fault, String source, Path directory) throws Exception {
    String changed = source;
    for (Edit edit : fault.edits) {
      changed = edit.apply(changed);
    }

    Path classes = compile(changed, directory);
    long start = System.nanoTime();
    Process process = start(classes, directory);
    if (!process.waitFor(6, TimeUnit.MINUTES)) {
      process.destroyForcibly().waitFor();
    }

    Path failure = directory.resolve("failure.txt");
    String found = Files.exists(failure) ? Files.readAllLines(failure).getFirst() : "nothing";
    boolean expected = fault.detectedBy.contains(found);
    System.out.printf(
        "%s %s: found %s after %d s, expected %s%n",
        expected ? "OK" : "MISSED",
        fault.name,
        found,
        TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start),
        fault.detectedBy);
    return expected;
  }

  private static Path compile(String source, Path directory) throws IOException {
    Path classes = Files.createDirectories(directory.resolve("classes"));
    Path file = directory.resolve("RingBlockingQueue.java");
    Files.writeString(file, source);
    int result =
        ToolProvider.getSystemJavaCompiler()
            .run(
                null,
                null,
                null,
                "-proc:none",
                "-cp",
                System.getProperty("java.class.path"),
                "-d",
                classes.toString(),
                file.toString());
    if (result != 0) {
      throw new IllegalStateException("The changed queue does not compile: " + file);
    }

    return classes;
  }

  private static Process start(Path classes, Path directory) throws IOException {
    String separator = System.getProperty("path.separator");
    return new ProcessBuilder(
            Path.of(System.getProperty("java.home"), "bin", "java").toString(),
            "-Xmx512m",
            "-XX:ActiveProcessorCount=4",
            "-cp",
            classes + separator + System.getProperty("java.class.path"),
            Soak.class.getName(),
            "minutes=4",
            "seed=1",
            "phase=2",
            "heapDump=false",
            "out=" + directory)
        .redirectErrorStream(true)
        .redirectOutput(directory.resolve("output.log").toFile())
        .start();
  }
}
