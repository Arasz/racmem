Feature: All background work goes through a two-lane executor
  As the person who runs a racmem server on their own machine
  I want all background work to run as requests through one executor
  So that background load is predictable and I can see what is waiting

  Rule: All background work goes through the executor

    Scenario: A trigger fires
      Given a timer, a file event, a write or a tool call
      When it has background work to start
      Then it only puts a request in a topic
      # Digests and folder scans are exempt (ADR-0174, amendment 2026-12-25): the watch scheduler runs them.

    Scenario: New code starts its own background loop
      Given a loop, timer or task that is not on the approved list
      When the architecture test runs
      Then it fails and names the file

  Rule: Each lane runs one turn at a time, and digests and scans have their own process limit

    Scenario: Both lanes have many requests
      Given several requests in each lane
      When the executor runs
      Then one embedding turn and one other turn run at the same time and no third turn starts

    Scenario: Many watched files change at once
      Given 40 changed files in several watches
      When the watch scheduler ticks
      Then at most 4 digests and 1 folder scan run in the process

    Scenario: A foreground request needs an embedding
      Given both background lanes have active turns
      When search embeds its query or add_memory embeds its first chunk
      Then that embedding runs on the request path without an executor slot

  Rule: A lane serves each ready topic once per round in the declared order

    Scenario: All lane 2 topics have requests and two topics stay busy
      Given every lane 2 topic has a request and logs have more work after one turn
      When lane 2 completes a round
      Then it runs one turn each for log flush, metrics flush, maintenance check, maintenance job, sweep and extraction in that order
      And it returns to the log topic at the start of the next round

  Rule: A turn takes at most the task's unit limit

    Scenario: More rows wait than one batch
      Given 300 rows that wait for an embedding and a batch of 128
      When the drain runs until its topic is empty
      Then its turns take 128, 128 and 44 rows

    Scenario: One row of a full batch fails
      Given 130 rows that wait, a batch of 128 and one row that fails
      When the first turn ends
      Then the drain requests another turn without waiting for a timer

    # Planned, slice S8.
    Scenario: The sweep has more expired entries than one turn may take
      Given more than 128 expired entries across projects where destructive cleanup is permitted
      When the sweep completes its pass
      Then each turn examines at most 128 project entry rows and deletes at most 128 actual entry rows
      And all eligible rows in the pass are deleted

    # Planned, slice S8.
    Scenario: The first sweep page contains no eligible rows
      Given the first 128 project entry rows are ineligible or shared-protected
      And later rows are eligible
      When the sweep runs both pages
      Then the first turn advances the cursor without deleting a row
      And a later turn deletes the eligible rows
      And every protected row remains

    # Planned, slice S8.
    Scenario: Extraction reads the shared index
      Given more shared entries than one read may take
      When extraction runs a turn
      Then it reads no more than its limit

  Rule: A topic lags while it is not empty

    Scenario: The drain reports its progress
      Given 300 rows wait when the drain goes from idle to busy
      When it has processed 128 rows
      Then its lag figure is 172

    Scenario: The work is done
      Given the drain has a lag figure above 0
      When its topic becomes empty and no row waits
      Then the figure returns to 0

    Scenario: An idle server
      Given no work for 10 minutes
      When the timers keep sending requests
      Then no lag figure is written to the bank

  Rule: A request that fails three times is dropped, except a maintenance job and a model migration

    Scenario: A maintenance job fails every time
      Given a job whose turn always fails
      When the checks continue
      Then it runs once and then waits 15 s, twice as long after each failure, up to 1 h
      And a model migration waits up to 5 minutes

    Scenario: A new user request clears the delay
      Given a failed migration or repair waits for its next try
      When the user requests it again
      Then it can run at the next check

    Scenario: A request fails every time
      Given a request, other than a job or a migration, whose turn always fails
      When it has failed 3 times
      Then it is dropped and the other requests run

    Scenario: A new trigger arrives while a failing request waits
      Given a request that has failed 2 times waits in its topic
      When a trigger sends the same request again
      Then the topic holds one request that has failed 2 times

    Scenario: One row fails every attempt
      Given one row that always fails and one row behind it that succeeds
      When the drain runs until the failing row reaches its attempt limit
      Then the failing row is parked and the other row is done

    Scenario: A duplicate arrives during the third failing turn
      Given a coalesced request has failed twice
      When its third turn fails after another trigger submits the same request
      Then no retry or pending duplicate remains for that request
      And a later trigger can start a fresh request

  Rule: Lane 1 visits priority before backlog in each round

    # Planned, slice S8.
    Scenario: A memory is added behind a large backlog
      Given 10000 rows wait for an embedding
      When an agent adds a memory with several chunks just after the priority visit
      Then its pending chunks are selected at the next priority visit before that round's backlog
      And the foreground chunk is not embedded twice

  Rule: A maintenance job runs as one request at a time

    Scenario: The default vacuum cadence elapses on a bank with free pages
      Given no configured vacuum interval, 1 hour has passed since the last regular vacuum
      And at least 10 percent of the pages and at least 64 MB are free
      When lane 2 runs the maintenance check
      Then the vacuum runs once

    Scenario: A compact bank is not vacuumed
      Given fewer than 10 percent of the pages or fewer than 64 MB are free
      When lane 2 runs the maintenance checks of 25 hours
      Then no vacuum turn is due
      And the checks write nothing to the bank

    Scenario: A backlog defers the vacuum for at most 24 hours
      Given enough pages are free and a digest or embed backlog waits
      When the backlog has deferred the vacuum for 24 hours
      Then the vacuum runs once

    Scenario: The operator configured a longer vacuum interval
      Given a vacuum interval of 1 day and 4 hours have passed since the last regular vacuum
      When lane 2 checks whether the vacuum is due
      Then no vacuum turn is due

    Scenario: A bank that needs no vacuum gets statistics once a day
      Given a bank with rows and no planner statistics
      When the daily statistics job runs
      Then the planner statistics include its tables

    Scenario: A job that closes lane 1 meets a migration turn
      Given lane 1 runs a model migration turn
      When lane 2 takes a job that needs lane 1 closed
      Then the job is deferred with no ledger stamp and no failure
      And lane 2 goes on with the log flush and the next check queues the job again

    Scenario: A vacuum job waits for an active turn
      Given lane 1 has an active turn that is not a migration and more requests are queued
      When lane 2 takes the regular vacuum or vector-table reclaim request
      Then the active turn finishes before the vacuum job starts
      And no new lane 1 turn starts before the job exits
      And pending lane 1 work resumes after the job exits

    Scenario: Lane 1 receives work while a vacuum job runs
      Given lane 2 has closed lane 1 admission for a vacuum job
      When a lane 1 request arrives
      Then the request waits for the job to exit
      And the job releases the pause on success, failure or cancellation

    Scenario: A model migration is requested
      Given a user starts a model migration
      When lane 1 is free
      Then the migration runs there

  Rule: A tool call waits outside the executor for its scheduled result

    # Planned, slice S8.
    Scenario: A manual cleanup needs multiple sweep turns
      Given a caller requests cleanup for a project that needs multiple pages
      When the executor runs those pages with other topic turns between them
      Then the caller receives the full candidates and deleted hashes after the final turn
      And a dry run through the same pages returns candidates and performs no deletions

    # Planned, slice S8.
    Scenario: A sharing call needs multiple extraction turns
      Given a sharing call needs more than one bounded read
      When the executor completes the operation
      Then the caller receives the existing sharing result

    # Planned, slice S8.
    Scenario: A scheduled operation cannot complete
      Given a tool caller submits an operation for execution
      When the queue refuses it, the operation fails terminally, the caller cancels or the host shuts down
      Then the caller receives the corresponding error or cancellation
      And no completion remains pending

  Rule: A full digest topic loses no file

    # Not built. ADR-0174 amendment 2026-12-25 keeps digests in the watch scheduler (D1), so there is no digest topic.
    Scenario: A mass edit is larger than the digest topic
      Given more file changes than the digest topic can hold
      When the executor has finished
      Then every changed file is digested

  Rule: A failing task does not stop its lane

    Scenario: A task throws during its turn
      Given two requests where the first one throws
      When the lane runs
      Then the second still runs and the failure is logged

  Rule: The database is the durable record of waiting work

    Scenario: The server restarts with work waiting
      Given work is waiting and the server stops before doing it
      When the server starts again
      Then the work is done without a new write

  Rule: Shutdown is bounded

    Scenario: A task is running when the server stops
      Given a task whose turn does not return on its own
      When the server stops
      Then the host stops waiting within 10 seconds
      And a final log flush runs if the sink and time remain available, and the final metrics flush follows it

    Scenario: A regular flush still owns the sink at the deadline
      Given a regular log flush has not returned
      When the host shutdown budget expires
      Then shutdown records a skipped final attempt and stops waiting
      And only the original flush owns the sink

    Scenario: A job is stopped part way
      Given a job that is cancelled by shutdown part way
      When the server starts again
      Then the job is not marked done and runs again with the same result

  Rule: Log flushes recover a blocked lane within the buffer and turn limits

    Scenario: Lane 2 resumes after a burst of 10000 logs
      Given an empty 16384-entry default log buffer and a vacuum that keeps lane 2 busy
      When the server writes 10000 distinct log records and lane 2 resumes with a writable log store
      Then each record reaches storage exactly once and the dropped-record count stays zero
      And each flush turn takes at most 2000 rows and requests a follow-up when more remain
      And lane 2 advances to the next topic between flush turns
