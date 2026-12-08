# Operating Systems Project 2
Github Link: https://github.com/fafrah/OS_Project2

### Project Overview

This project implements a multithreaded producer-consumer simulation using Java 17.
It uses a bounded FIFO queue to allow the multiple producer threads to create jobs and multiple consumer threads to process them.


The following two synchronization methods are implemented in the program:

1. Condition Variable Mode using ReentrantLock and Condition variables.
2. Semaphore Mode using Semaphore objects and ReentrantLock.

Also both implementations use a limited queue capacity and they record events in CSV files.

### Requirements

- At least Java JDK 17 or later
- Windows PowerShell or any other terminal (VSCode works as well)

### Project Structure

- "src/" has the Java source files.
- "checker/" has the independent trace checker.
- "config/" has the public, personal, stress, and edge-case configurations.
- "traces/" has the generated CSV event logs and summary files.
- "evidence/" has the concurrency experiment results and testing evidence.

### Compiling the Program

Open a terminal in the main project directory and run:
    javac -d out src\*.java checker\TraceChecker.java


### Running the Program

Run Condition Variable Mode:
    java -cp out Main cv config/public.txt traces/cv/public/events.csv


Run Semaphore Mode:
    java -cp out Main sem config/public.txt traces/sem/public/events.csv


Replace "config/public.txt" with another configuration file to run another test.

### Running the Trace Checker

Check the Condition Variable trace:
    java -cp out TraceChecker config/public.txt traces/cv/public/events.csv


Check the Semaphore trace:
    java -cp out TraceChecker config/public.txt traces/sem/public/events.csv


A valid trace will display the following:

"PASS: Trace is valid."

An invalid trace displays a failure message and returns a nonzero exit code.

### Testing

The following tests were performed:

- Public configuration
- Personal configuration
- Tiny buffer with capacity 1
- No-work configuration with zero jobs
- Few jobs with more consumers than jobs
- Stress test with 2,000 jobs, 8 producers, and 8 consumers
- Five stress runs for each synchronization mode
- Invalid configuration tests
- Corrupted trace tests
- Thread smoke test
- Forced race-condition experiment
- Repaired race-condition experiment
- Job calculation test
- Configuration loading test

Both queue implementations successfully completed the tested workloads, and their traces also passed validation.

### Output

- "events.csv": records queue and job events.
- "summary.txt": records job totals, result sum, maximum occupancy, and elapsed time.

The trace checker independently validates the generated event log.
