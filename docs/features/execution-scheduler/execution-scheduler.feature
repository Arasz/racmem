Feature: All background work goes through a two-lane executor
  As the person who runs a racmem server on their own machine
  I want all background work to run as requests through one executor
  So that background load is predictable and I can see what is waiting

  Rule: All background work goes through the executor

    Scenario: A trigger fires
      Given a timer, a file event, a write or a tool call
      When it has background work to start
      Then it only puts a request in a topic

    Scenario: New code starts its own background loop
      Given a loop, timer or task that is not on the approved list
      When the architecture test runs
      Then it fails and names the file

  Rule: At most two background tasks run at once

    Scenario: Both lanes have many requests
      Given several requests in each lane
      When the executor runs
      Then one embedding task and one other task run at the same time and no third task starts

  Rule: A lane serves its topics in the declared order

    Scenario: Many digests wait with one sweep
      Given 100 digest requests and 1 sweep request
      When lane 2 goes through its topics once
      Then one digest and the sweep have run

  Rule: A turn takes at most the task's unit limit

    Scenario: More rows wait than one batch
      Given 300 rows that wait for an embedding and a batch of 128
      When the drain runs until its topic is empty
      Then its turns take 128, 128 and 44 rows

    Scenario: One row of a full batch fails
      Given 130 rows that wait, a batch of 128 and one row that fails
      When the first turn ends
      Then the drain requests another turn without waiting for a timer

    Scenario: The sweep has more expired entries than one turn may take
      Given expired entries for three turns
      When the sweep runs until its topic is empty
      Then each turn deletes at most its limit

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

  Rule: A request that fails three times is dropped

    Scenario: A request fails every time
      Given a request whose turn always fails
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

  Rule: A priority write is embedded first

    Scenario: A memory is added behind a large backlog
      Given 10000 rows wait for an embedding
      When an agent adds a memory with several chunks
      Then those chunks are embedded in the next drain turn

  Rule: A maintenance job runs as one request at a time

    Scenario: A vacuum is due
      Given 4 hours have passed since the last vacuum
      When lane 2 takes the maintenance request
      Then the vacuum runs once and no embedding turn starts until it ends

    Scenario: A model migration is requested
      Given a user starts a model migration
      When lane 1 is free
      Then the migration runs there

  Rule: A full digest topic loses no file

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
      Then shutdown ends within 10 seconds and the log flush runs last

    Scenario: A job is stopped part way
      Given a job that is cancelled by shutdown part way
      When the server starts again
      Then the job is not marked done and runs again with the same result

  Rule: Logs survive a long turn

    Scenario: Lane 2 is busy for a long time
      Given a vacuum that keeps lane 2 busy
      When the server writes 10000 log lines
      Then no log line is dropped
