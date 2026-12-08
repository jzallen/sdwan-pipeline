Feature: Opening and resolving network incidents
  The operations team should be told about outages that last, not about
  every brief drop. A device or link must stay down for a hold period
  before an incident is opened, and the incident is resolved when the
  device or link is seen healthy again.

  Readings for each device arrive about every 3 minutes. Each reading says
  when it was taken, whether the device is connected, offline or not
  monitored, and the state of each of its links. All times below are the
  times readings were taken, not the times they arrive.

  The hold starts at the first offline or disconnected reading. An incident
  opens at the first reading taken at or after the end of the hold, and its
  opening time is the end of the hold.

  Background:
    Given the hold period for a device outage is 5 minutes
    And the hold period for a link failure is 10 minutes
    And device "EDGE-1" with links "GE1" and "GE2" is healthy

  Rule: A device outage becomes an incident only after it has lasted 5 minutes

    Scenario: A short device outage raises no incident
      When a reading at 10:00 reports device "EDGE-1" offline
      And a reading at 10:03 reports device "EDGE-1" connected
      Then no incident is opened for device "EDGE-1"

    Scenario: A lasting device outage opens an incident at the first reading past the hold
      When a reading at 10:00 reports device "EDGE-1" offline
      And a reading at 10:03 reports device "EDGE-1" offline
      Then no incident is opened for device "EDGE-1"
      When a reading at 10:06 reports device "EDGE-1" offline
      Then a device outage incident is opened for "EDGE-1"
      And the incident start time is 10:00
      And the incident opening time is 10:05

    Scenario: The hold is measured from the first offline reading
      When a reading at 10:02 reports device "EDGE-1" offline
      And a reading at 10:05 reports device "EDGE-1" offline
      Then no incident is opened for device "EDGE-1"
      When a reading at 10:08 reports device "EDGE-1" offline
      Then a device outage incident is opened for "EDGE-1"
      And the incident start time is 10:02
      And the incident opening time is 10:07

    Scenario: A recovery past the hold opens and resolves the incident at once
      When a reading at 10:02 reports device "EDGE-1" offline
      And a reading at 10:05 reports device "EDGE-1" offline
      And a reading at 10:08 reports device "EDGE-1" connected
      Then a device outage incident is opened for "EDGE-1" with opening time 10:07
      And the incident is resolved at 10:08

    Scenario: A device that stops reporting while offline still gets an incident
      When a reading at 10:02 reports device "EDGE-1" offline
      And no further readings arrive for device "EDGE-1"
      And readings for other devices continue until 10:12
      Then a device outage incident is opened for "EDGE-1"
      And the incident opening time is 10:07

  Rule: A link failure becomes an incident only after it has lasted 10 minutes

    Scenario: A short link failure raises no incident
      When a reading at 10:00 reports link "GE1" on device "EDGE-1" disconnected
      And a reading at 10:06 reports link "GE1" on device "EDGE-1" stable
      Then no incident is opened for link "GE1" on device "EDGE-1"

    Scenario: A lasting link failure opens an incident
      When a reading at 10:00 reports link "GE1" on device "EDGE-1" disconnected
      And a reading at 10:09 reports link "GE1" on device "EDGE-1" disconnected
      Then no incident is opened for link "GE1" on device "EDGE-1"
      When a reading at 10:12 reports link "GE1" on device "EDGE-1" disconnected
      Then a link failure incident is opened for link "GE1" on device "EDGE-1"
      And the incident start time is 10:00
      And the incident opening time is 10:10

    Scenario: A link failure is not a device outage
      When a reading at 10:00 reports link "GE1" on device "EDGE-1" disconnected
      And a reading at 10:12 reports link "GE1" on device "EDGE-1" disconnected
      Then a link failure incident is opened for link "GE1" on device "EDGE-1"
      And no incident is opened for device "EDGE-1"

    Scenario: Each link is judged on its own
      When a reading at 10:00 reports link "GE1" on device "EDGE-1" disconnected
      And a reading at 10:12 reports link "GE1" on device "EDGE-1" disconnected
      And the same reading reports link "GE2" on device "EDGE-1" stable
      Then a link failure incident is opened for link "GE1" on device "EDGE-1"
      And no incident is opened for link "GE2" on device "EDGE-1"

  Rule: Repeated bad readings change nothing

    Scenario: Further offline readings do not restart the hold
      When a reading at 10:01 reports device "EDGE-1" offline
      And a reading at 10:04 reports device "EDGE-1" offline
      And a reading at 10:07 reports device "EDGE-1" offline
      Then a device outage incident is opened for "EDGE-1"
      And the incident start time is 10:01

    Scenario: An open incident is not reported again
      Given a device outage incident is open for "EDGE-1"
      When a further reading reports device "EDGE-1" offline
      Then no new incident is opened for device "EDGE-1"

  Rule: A healthy reading is only news when it ends an incident

    Scenario: A healthy reading for a healthy device reports nothing
      When a reading at 10:03 reports device "EDGE-1" connected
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
      When a reading at 10:13 reports device "EDGE-1" offline
      And a reading at 10:16 reports device "EDGE-1" offline
      Then no new incident is opened for device "EDGE-1"
      When a reading at 10:19 reports device "EDGE-1" offline
      Then a new device outage incident is opened for "EDGE-1"
      And the incident start time is 10:13

  Rule: When the whole device is offline, the device is the problem, not its links

    Scenario: An offline device raises one incident, not one per link
      When a reading at 10:00 reports device "EDGE-1" offline
      And a reading at 10:06 reports device "EDGE-1" offline
      And the same reading reports links "GE1" and "GE2" disconnected
      Then a device outage incident is opened for "EDGE-1"
      And no incident is opened for link "GE1" on device "EDGE-1"
      And no incident is opened for link "GE2" on device "EDGE-1"

    Scenario: A link failure still on hold is dropped when the device goes offline
      When a reading at 10:00 reports link "GE1" on device "EDGE-1" disconnected
      And a reading at 10:03 reports device "EDGE-1" offline
      And a reading at 10:09 reports device "EDGE-1" offline
      And a reading at 10:12 reports device "EDGE-1" offline
      Then a device outage incident is opened for "EDGE-1"
      And no incident is opened for link "GE1" on device "EDGE-1"

    Scenario: A link still down after the device recovers starts a fresh hold
      Given link "GE1" on device "EDGE-1" was disconnected when the device went offline
      When a reading at 10:15 reports device "EDGE-1" connected
      And the same reading reports link "GE1" on device "EDGE-1" disconnected
      Then no incident is opened for link "GE1" on device "EDGE-1"
      When a reading at 10:24 reports link "GE1" on device "EDGE-1" disconnected
      Then no incident is opened for link "GE1" on device "EDGE-1"
      When a reading at 10:27 reports link "GE1" on device "EDGE-1" disconnected
      Then a link failure incident is opened for link "GE1" on device "EDGE-1"
      And the incident start time is 10:15

    Scenario: A link incident already open is not resolved by the device going offline
      Given a link failure incident is open for link "GE1" on device "EDGE-1"
      When a reading reports device "EDGE-1" offline
      Then the link failure incident for link "GE1" on device "EDGE-1" stays open
      When a reading reports device "EDGE-1" connected
      And the same reading reports link "GE1" on device "EDGE-1" stable
      Then the link failure incident for link "GE1" on device "EDGE-1" is resolved

  Rule: A device that is not monitored is neither down nor recovered

    Scenario: A never-activated device raises no incident however long it stays that way
      Given device "EDGE-20" has never been activated
      When readings report device "EDGE-20" as not monitored for 30 minutes
      Then no incident is opened for device "EDGE-20"

    Scenario: A not-monitored reading during an outage keeps the hold running
      When a reading at 10:02 reports device "EDGE-1" offline
      And a reading at 10:05 reports device "EDGE-1" as not monitored
      And a reading at 10:08 reports device "EDGE-1" offline
      Then a device outage incident is opened for "EDGE-1"
      And the incident start time is 10:02
      And the incident opening time is 10:07

    Scenario: A device taken out of service while down still opens once its hold runs out
      When a reading at 10:02 reports device "EDGE-1" offline
      And a reading at 10:05 reports device "EDGE-1" as not monitored
      And a reading at 10:08 reports device "EDGE-1" as not monitored
      Then a device outage incident is opened for "EDGE-1"
      And the incident opening time is 10:07

    Scenario: A not-monitored reading does not count as a recovery
      Given a device outage incident is open for "EDGE-1"
      When a reading reports device "EDGE-1" as not monitored
      Then the device outage incident for "EDGE-1" stays open

  Rule: A reading older than one already applied is ignored

    Scenario: An older reading that arrives late cannot undo a newer one
      Given a device outage incident is open for "EDGE-1"
      When a reading taken at 10:09 reports device "EDGE-1" offline
      And a reading taken at 10:08 arrives afterwards and reports device "EDGE-1" connected
      Then the device outage incident for "EDGE-1" stays open
      And the late reading is counted as dropped

    Scenario: An older offline reading cannot start a hold for an outage already over
      When a reading taken at 10:06 reports device "EDGE-1" connected
      And a reading taken at 10:02 arrives afterwards and reports device "EDGE-1" offline
      Then no hold is started for device "EDGE-1"
      And the late reading is counted as dropped

    Scenario: The same reading arriving twice is applied once
      When a reading taken at 10:02 reports device "EDGE-1" offline
      And the same reading taken at 10:02 arrives again
      Then the second copy is counted as dropped

  Rule: Replaying the readings gives the same incidents

    Scenario: A replay of the readings republishes the same incidents
      Given an 8-minute device outage of "EDGE-1" was opened and resolved
      When the job is redeployed and reads every reading again from the start
      Then the incident is opened and resolved again
      And it has the same incident ID, start, opening and resolution times

  Rule: Every incident says who is affected

    Scenario: An incident carries the customer and site of the device
      Given device "EDGE-1" belongs to company "Northwind Clinics" at site "SITE-1001"
      When a device outage incident is opened for "EDGE-1"
      Then the incident names company "Northwind Clinics" and site "SITE-1001"

    Scenario: A device missing from company inventory still gets an incident
      Given device "EDGE-19" is not in the company inventory
      When a reading at 10:00 reports device "EDGE-19" offline
      And a reading at 10:06 reports device "EDGE-19" offline
      Then a device outage incident is opened for "EDGE-19"
      And the incident is marked as having no known company

    @assumption
    Scenario: An unmanaged device still gets an incident
      Given device "EDGE-23" has management status "Unmanaged"
      When a reading at 10:00 reports device "EDGE-23" offline
      And a reading at 10:06 reports device "EDGE-23" offline
      Then a device outage incident is opened for "EDGE-23"
      And the incident shows management status "Unmanaged"
