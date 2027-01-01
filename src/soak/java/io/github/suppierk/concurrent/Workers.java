package io.github.suppierk.concurrent;

interface Workers {
  void execute(Job job);

  // The number of jobs that can certainly run at the same time.
  int capacity();

  // The number of threads that should be asleep in the queue while there is no work.
  int expectedSleepers();

  void nextRound();

  void stop() throws Exception;

  String describe();
}
