Feature: One scheduler runs the server's background work
  As the person who runs a racmem server on their own machine
  I want the server's background work to run in a fixed order with a known limit per turn
  So that background load is predictable and I can see what is waiting

  Rule: Only one background task runs at a time

    Scenario: Two tasks have work in the same round
      Given two registered tasks that both have work
      When the scheduler runs a round
      Then the second task starts only after the first task has finished its turn

  Rule: A maintenance job does not run twice at once

    Scenario: The poll and the heavy pass meet
      Given the heavy pass is running a job
      When the poll finds the same job due
      Then the poll gives up its turn without waiting
      And the job runs once

  Rule: Tasks run in their declared order

    Scenario: Tasks are registered in a different order than declared
      Given tasks declared as first, second and third, registered in reverse
      When the scheduler runs a round
      Then they run as first, second, third

  Rule: A task that is not due takes no turn

    Scenario: Only the second task is due
      Given a first task due in 2 hours and a second task due in 1 hour
      When 1 hour passes
      Then the second task runs and the first is not called

  Rule: A task is first due one interval after start

    Scenario: The server has just started
      Given a task with an interval of 1 hour
      When the server has run for less than 1 hour
      Then the task has not run

  Rule: A turn takes at most the task's unit limit

    Scenario: More work waits than one turn may take
      Given a task with a limit of 10 units and 25 units waiting
      When the scheduler runs one round
      Then 10 units are done and 15 are left for later rounds

    Scenario: A turn runs longer than expected
      Given a task whose turn takes longer than its expected time
      When the turn ends
      Then the overrun is counted and the turn's work is kept

  Rule: Lag is what still waits after a turn

    Scenario: Work is left over
      Given a task with a limit of 10 units and 25 units waiting
      When its turn ends
      Then its reported lag is 15

  Rule: A request is not lost while a task runs

    Scenario: A signal arrives during the task's turn
      Given a task whose turn is running
      When new work is signalled for it
      Then the task gets one more turn without waiting for its timer

  Rule: A request that always fails does not block the others

    Scenario: One row fails every attempt
      Given one row that always fails and one row behind it that succeeds
      When the scheduler runs until the failing row reaches its attempt limit
      Then the failing row is parked and the other row is done

  Rule: A failing task does not stop the scheduler

    Scenario: A task throws during its turn
      Given two tasks with work, where the first one throws
      When the scheduler runs a round
      Then the second task still runs and the failure is logged

  Rule: The database is the durable record of waiting work

    Scenario: The server restarts with work waiting
      Given work is waiting and the server stops before doing it
      When the server starts again
      Then the work is done without a new request

  Rule: Shutdown is bounded

    Scenario: A task is running when the server stops
      Given a task whose turn does not return on its own
      When the server stops
      Then shutdown ends within 10 seconds and the log flush runs last

    Scenario: A job is stopped part way
      Given a job that is cancelled by shutdown part way
      When the server starts again
      Then the job is not marked done and runs again with the same result

  Rule: Every background task is registered

    Scenario: A task type exists and is not registered
      Given a background task type in the server
      When the registered tasks are compared with the task types that exist
      Then a missing registration is reported as a failure

  Rule: Moving a service onto the scheduler keeps what it does

    Scenario: A moved service keeps its cadence and results
      Given a service that has moved onto the scheduler
      When its interval passes
      Then it does the same work at the same cadence as before

  @deferred
  Scenario: Parallel work inside a task stays under one shared limit

  @deferred
  Scenario: The heavy maintenance pass runs as a scheduler task

  @deferred
  Scenario: CPU use during a mass edit is capped

  Rule: Work that arrives wakes the scheduler

    Scenario: A write is embedded without waiting for the clock
      Given an idle scheduler
      When a write signals the embed drain
      Then the drain runs at once

    Scenario: A signal arrives while the drain runs
      Given the drain is running
      When a write signals the embed drain
      Then exactly one more drain run follows
