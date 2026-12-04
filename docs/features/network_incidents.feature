Feature: Opening and resolving network incidents
  The operations team should be told about outages that last, not about
  every brief drop. A device or link must stay down for a hold period
  before an incident is opened, and the incident is resolved when the
  device or link is seen healthy again.

  Readings for each device arrive about every 3 minutes. Each reading says
  whether the device is connected or offline, since when, and the state of
  each of its links.

  Background:
    Given the hold period for a device outage is 5 minutes
    And the hold period for a link failure is 10 minutes
    And device "EDGE-1" with links "GE1" and "GE2" is healthy

  Rule: A device outage becomes an incident only after it has lasted 5 minutes

    Scenario: A short device outage raises no incident
      When a reading at 10:02 reports device "EDGE-1" offline since 10:00
      And a reading at 10:05 reports device "EDGE-1" connected since 10:03
      Then no incident is opened for device "EDGE-1"

    Scenario: A lasting device outage opens an incident
      When a reading at 10:02 reports device "EDGE-1" offline since 10:00
      And a reading at 10:05 reports device "EDGE-1" offline since 10:00
      Then a device outage incident is opened for "EDGE-1"
      And the incident start time is 10:00

    Scenario: The hold is measured from when the device went down, not from when it was first seen down
      When a reading at 10:04 reports device "EDGE-1" offline since 10:00
      Then no incident is opened for device "EDGE-1"
      When a reading at 10:07 reports device "EDGE-1" offline since 10:00
      Then a device outage incident is opened for "EDGE-1"
      And the incident start time is 10:00

    Scenario Outline: An 8-minute device outage opens an incident whenever the readings happen to fall
      When a reading at <first> reports device "EDGE-1" offline since 10:00
      And a reading at <second> reports device "EDGE-1" offline since 10:00
      And a reading at <third> reports device "EDGE-1" <third state> since <third since>
      And a reading at <fourth> reports device "EDGE-1" connected since 10:08
      Then exactly one device outage incident is opened for "EDGE-1"
      And the incident is resolved

      Examples:
        | first | second | third | third state | third since | fourth |
        | 10:00 | 10:03  | 10:06 | offline     | 10:00       | 10:09  |
        | 10:01 | 10:04  | 10:07 | offline     | 10:00       | 10:10  |
        | 10:02 | 10:05  | 10:08 | connected   | 10:08       | 10:11  |

    Scenario: An outage that outlasted the hold is still reported when its recovery is the first news of it
      When a reading at 10:02 reports device "EDGE-1" offline since 10:00
      And a reading at 10:08 reports device "EDGE-1" connected since 10:07
      Then a device outage incident is opened for "EDGE-1"
      And the incident start time is 10:00
      And the incident is resolved

    Scenario: A device that stops reporting while offline still gets an incident
      When a reading at 10:02 reports device "EDGE-1" offline since 10:00
      And no further readings arrive for device "EDGE-1"
      And readings for other devices continue until 10:10
      Then a device outage incident is opened for "EDGE-1"

  Rule: A link failure becomes an incident only after it has lasted 10 minutes

    Scenario: A short link failure raises no incident
      When a reading at 10:03 reports link "GE1" on device "EDGE-1" disconnected since 10:00
      And a reading at 10:06 reports link "GE1" on device "EDGE-1" stable
      Then no incident is opened for link "GE1" on device "EDGE-1"

    Scenario: A lasting link failure opens an incident
      When a reading at 10:03 reports link "GE1" on device "EDGE-1" disconnected since 10:00
      And a reading at 10:09 reports link "GE1" on device "EDGE-1" disconnected since 10:00
      Then no incident is opened for link "GE1" on device "EDGE-1"
      When a reading at 10:12 reports link "GE1" on device "EDGE-1" disconnected since 10:00
      Then a link failure incident is opened for link "GE1" on device "EDGE-1"
      And the incident start time is 10:00

    Scenario: A link failure is not a device outage
      When a reading at 10:12 reports link "GE1" on device "EDGE-1" disconnected since 10:00
      Then a link failure incident is opened for link "GE1" on device "EDGE-1"
      And no incident is opened for device "EDGE-1"

    Scenario: Each link is judged on its own
      When a reading at 10:12 reports link "GE1" on device "EDGE-1" disconnected since 10:00
      And the same reading reports link "GE2" on device "EDGE-1" stable
      Then a link failure incident is opened for link "GE1" on device "EDGE-1"
      And no incident is opened for link "GE2" on device "EDGE-1"

  Rule: Repeated bad readings change nothing

    Scenario: Further offline readings do not restart the hold
      When a reading at 10:01 reports device "EDGE-1" offline since 10:00
      And a reading at 10:04 reports device "EDGE-1" offline since 10:00
      And a reading at 10:07 reports device "EDGE-1" offline since 10:00
      Then a device outage incident is opened for "EDGE-1"
      And the incident start time is 10:00

    Scenario: An open incident is not reported again
      Given a device outage incident is open for "EDGE-1"
      When a further reading reports device "EDGE-1" offline
      Then no new incident is opened for device "EDGE-1"

  Rule: A healthy reading is only news when it ends an incident

    Scenario: A healthy reading for a healthy device reports nothing
      When a reading at 10:03 reports device "EDGE-1" connected since 09:00
      Then nothing is reported for device "EDGE-1"

    Scenario: The first healthy reading after a device incident resolves it
      Given a device outage incident is open for "EDGE-1"
      When a reading reports device "EDGE-1" connected
      Then the device outage incident for "EDGE-1" is resolved
      When another reading reports device "EDGE-1" connected
      Then nothing further is reported for device "EDGE-1"

    Scenario: The first healthy reading after a link incident resolves it
      Given a link failure incident is open for link "GE1" on device "EDGE-1"
      When a reading reports link "GE1" on device "EDGE-1" stable
      Then the link failure incident for link "GE1" on device "EDGE-1" is resolved

    Scenario: A device that goes down again after recovering starts a new hold
      Given a device outage incident for "EDGE-1" was resolved at 10:10
      When a reading at 10:22 reports device "EDGE-1" offline since 10:20
      Then no incident is opened for device "EDGE-1"
      When a reading at 10:25 reports device "EDGE-1" offline since 10:20
      Then a new device outage incident is opened for "EDGE-1"
      And the incident start time is 10:20

  Rule: When the whole device is offline, the device is the problem, not its links

    Scenario: An offline device raises one incident, not one per link
      When a reading at 10:12 reports device "EDGE-1" offline since 10:00
      And the same reading reports links "GE1" and "GE2" disconnected
      Then a device outage incident is opened for "EDGE-1"
      And no incident is opened for link "GE1" on device "EDGE-1"
      And no incident is opened for link "GE2" on device "EDGE-1"

    Scenario: A link failure still on hold is dropped when the device goes offline
      When a reading at 10:03 reports link "GE1" on device "EDGE-1" disconnected since 10:00
      And a reading at 10:06 reports device "EDGE-1" offline since 10:05
      And a reading at 10:12 reports device "EDGE-1" offline since 10:05
      Then a device outage incident is opened for "EDGE-1"
      And no incident is opened for link "GE1" on device "EDGE-1"

    Scenario: A link still down after the device recovers starts a fresh hold from the recovery
      Given link "GE1" on device "EDGE-1" was disconnected when the device went offline
      When a reading at 10:15 reports device "EDGE-1" connected since 10:14
      And the same reading reports link "GE1" on device "EDGE-1" disconnected
      Then no incident is opened for link "GE1" on device "EDGE-1"
      When a reading at 10:24 reports link "GE1" on device "EDGE-1" disconnected
      Then a link failure incident is opened for link "GE1" on device "EDGE-1"
      And the incident start time is 10:14

    Scenario: A link incident already open is not resolved by the device going offline
      Given a link failure incident is open for link "GE1" on device "EDGE-1"
      When a reading reports device "EDGE-1" offline
      Then the link failure incident for link "GE1" on device "EDGE-1" stays open
      When a reading reports device "EDGE-1" connected
      And the same reading reports link "GE1" on device "EDGE-1" stable
      Then the link failure incident for link "GE1" on device "EDGE-1" is resolved

  Rule: A device that was never activated is not monitored

    Scenario: A never-activated device raises no incident however long it stays that way
      Given device "EDGE-9" has never been activated
      When readings report device "EDGE-9" as never activated for 30 minutes
      Then no incident is opened for device "EDGE-9"

    Scenario: A device on hold that is reported as never activated raises no incident
      When a reading at 10:02 reports device "EDGE-1" offline since 10:00
      And a reading at 10:05 reports device "EDGE-1" as never activated
      Then no incident is opened for device "EDGE-1"

    Scenario: A never-activated reading does not count as a recovery
      Given a device outage incident is open for "EDGE-1"
      When a reading reports device "EDGE-1" as never activated
      Then the device outage incident for "EDGE-1" stays open

  Rule: Readings are judged in the order they were taken, not the order they arrive

    Scenario: An older reading that arrives late cannot undo a newer one
      When a reading taken at 10:06 reports device "EDGE-1" offline since 10:00
      And a reading taken at 10:03 arrives afterwards and reports device "EDGE-1" connected
      Then the device outage incident for "EDGE-1" stays open

    Scenario: An older offline reading cannot reopen a recovered device
      When a reading taken at 10:06 reports device "EDGE-1" connected since 10:03
      And a reading taken at 10:02 arrives afterwards and reports device "EDGE-1" offline since 10:00
      Then no incident is opened for device "EDGE-1"

  Rule: Every incident says who is affected

    Scenario: An incident carries the customer and site of the device
      Given device "EDGE-1" belongs to company "Northwind Clinics" at site "SITE-1001"
      When a device outage incident is opened for "EDGE-1"
      Then the incident names company "Northwind Clinics" and site "SITE-1001"

    Scenario: A device missing from company inventory still gets an incident
      Given device "EDGE-19" is not in the company inventory
      When a reading at 10:06 reports device "EDGE-19" offline since 10:00
      Then a device outage incident is opened for "EDGE-19"
      And the incident is marked as having no known company

    @assumption
    Scenario: An unmanaged device still gets an incident
      Given device "EDGE-23" has management status "Unmanaged"
      When a reading at 10:06 reports device "EDGE-23" offline since 10:00
      Then a device outage incident is opened for "EDGE-23"
      And the incident shows management status "Unmanaged"
