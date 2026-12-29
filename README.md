# Task Scheduler

A job scheduling engine in plain Java 21. It runs jobs on a pool of worker threads, with priorities, delays, retries and cancellation. It has no runtime dependencies.

## How it works

```mermaid
flowchart LR
    S[submit] --> D[DelayQueue<br/>waits until due]
    D --> P[PriorityBlockingQueue<br/>highest priority first]
    P --> W[Worker threads]
    W -->|success| OK[Succeeded]
    W -->|failure, retries left| D
    W -->|failure, no retries left| DL[Dead-letter queue]
    DL -->|replay| S
```

## Design decisions

- **Two queues instead of one.** A `DelayQueue` knows when a job is due but ignores priority. A `PriorityBlockingQueue` does the opposite. A single promoter thread moves jobs from the first to the second as they become due.
- **Exponential backoff with full jitter.** Each retry waits a random time up to a growing, capped limit, so jobs that failed together don't all retry together.
- **Running jobs can't be cancelled.** Once a worker picks up a job, only that worker changes its status. This keeps the choice between retrying and dead-lettering free of races without an extra lock.
- **Replay creates a new job.** A dead-lettered job stays finished. Replaying it submits a fresh copy with its retry count reset.

## Run the demo

You need JDK 21 or later.

```sh
javac -d out $(find core/src/main/java -name '*.java')
java -cp out com.taskscheduler.core.demo.Main
```

The demo shows priority ordering, a delayed job, a job that succeeds on its third attempt, a job that ends up dead-lettered, and a cancellation.

## Use it

```java
JobHandlerRegistry registry = new JobHandlerRegistry();
registry.register("email", job -> System.out.println("Sending " + job.getName()));

TaskScheduler scheduler = new TaskScheduler(3, registry, RetryPolicy.defaultPolicy());
scheduler.start();

scheduler.submit(Job.builder()
        .name("welcome-email")
        .type("email")
        .priority(10)
        .delay(2, TimeUnit.SECONDS)
        .maxRetries(3)
        .build());
```

## Current limits

- Jobs are kept in memory, so they are lost when the process stops.
- There are no automated tests yet.
