package bio.terra.stairctl.commands;

import bio.terra.stairctl.StairwayService;
import bio.terra.stairway.Control;
import bio.terra.stairway.Control.FlightMapEntry;
import bio.terra.stairway.FlightStatus;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.shell.core.command.annotation.Argument;
import org.springframework.shell.core.command.annotation.Command;
import org.springframework.shell.core.command.annotation.Option;
import org.springframework.stereotype.Component;

@Component
public class FlightCommands {
  private final StairwayService stairwayService;
  private final Output output;

  @Autowired
  public FlightCommands(StairwayService stairwayService, Output output) {
    this.stairwayService = stairwayService;
    this.output = output;
  }

  // -- Flight commands in alphabetical order --

  @Command(
      name = "count flights",
      description = "Count flights",
      availabilityProvider = CommandAvailability.CONNECTED)
  public void countFlights(@Option(shortName = 's', longName = "status") String status) {

    FlightStatus flightStatus = convertToFlightStatus(status);
    try {
      int count = stairwayService.getControl().countFlights(flightStatus);
      String context = Optional.ofNullable(status).map(s -> " with status " + s).orElse("");
      output.println("Found " + count + " flights" + context);
    } catch (Exception ex) {
      output.error("Count flights failed", ex);
    }
  }

  @Command(
      name = "count owned",
      description = "Count owned flights",
      availabilityProvider = CommandAvailability.CONNECTED)
  public void countOwned() {

    try {
      int count = stairwayService.getControl().countOwned();
      output.println("Found " + count + " owned flights");
    } catch (Exception ex) {
      output.error("Count flights failed", ex);
    }
  }

  @Command(
      name = "force fatal",
      description = "Force a flight to FATAL state (dismal failure)",
      availabilityProvider = CommandAvailability.CONNECTED)
  public void forceFatal(@Argument(index = 0, description = "flight id") String flightId) {
    try {
      Control.Flight flight = stairwayService.getControl().forceFatal(flightId);
      output.flightSummary(flight);
    } catch (Exception ex) {
      output.error("Force fatal failed", ex);
    }
  }

  @Command(
      name = "force ready",
      description = "Force a flight to the READY state (disown it)",
      availabilityProvider = CommandAvailability.CONNECTED)
  public void forceReady(@Argument(index = 0, description = "flight id") String flightId) {
    try {
      Control.Flight flight = stairwayService.getControl().forceReady(flightId);
      output.flightSummary(flight);
    } catch (Exception ex) {
      output.error("Disown flight failed", ex);
    }
  }

  @Command(
      name = "get flight",
      description = "Get one flight",
      availabilityProvider = CommandAvailability.CONNECTED)
  public void getFlight(
      @Option(longName = "log", description = "display log summary") boolean log,
      @Option(longName = "logmap", description = "display log detail with working map")
          boolean logmap,
      @Option(longName = "input", description = "display input map") boolean input,
      @Argument(index = 0, description = "flight id") String flightId) {
    try {
      Control.Flight flight = stairwayService.getControl().getFlight(flightId);
      List<FlightMapEntry> inputKeyValue = null;
      if (input) {
        inputKeyValue = stairwayService.getControl().inputQuery(flightId);
      }
      output.flightSummary(flight, inputKeyValue);

      if (log || logmap) {
        List<Control.LogEntry> logEntryList = stairwayService.getControl().logQuery(flightId);
        output.logList(flight, logEntryList, logmap);
      }
    } catch (Exception ex) {
      output.error("Get flight failed", ex);
    }
  }

  @Command(
      name = "list dismal",
      description = "List dismal failure flights",
      availabilityProvider = CommandAvailability.CONNECTED)
  public void listDismal(
      @Option(shortName = 'o', longName = "offset", defaultValue = "0") int offset,
      @Option(shortName = 'l', longName = "limit", defaultValue = "20") int limit) {
    listFlights(offset, limit, FlightStatus.FATAL.toString());
  }

  @Command(
      name = "list flights",
      description = "List flights",
      availabilityProvider = CommandAvailability.CONNECTED)
  public void listFlights(
      @Option(shortName = 'o', longName = "offset", defaultValue = "0") int offset,
      @Option(shortName = 'l', longName = "limit", defaultValue = "20") int limit,
      @Option(shortName = 's', longName = "status") String status) {

    FlightStatus flightStatus = convertToFlightStatus(status);
    try {
      List<Control.Flight> flightList =
          stairwayService.getControl().listFlightsSimple(offset, limit, flightStatus);
      output.flightList(offset, flightList);
    } catch (Exception ex) {
      output.error("List flights failed", ex);
    }
  }

  @Command(
      name = "list owned",
      description = "List owned flights",
      availabilityProvider = CommandAvailability.CONNECTED)
  public void listOwnedFlights(
      @Option(shortName = 'o', longName = "offset", defaultValue = "0") int offset,
      @Option(shortName = 'l', longName = "limit", defaultValue = "20") int limit) {

    try {
      List<Control.Flight> flightList = stairwayService.getControl().listOwned(offset, limit);
      output.flightList(offset, flightList);
    } catch (Exception ex) {
      output.error("List owned failed", ex);
    }
  }

  private FlightStatus convertToFlightStatus(String status) {
    if (status == null) {
      return null;
    }
    try {
      return FlightStatus.valueOf(status);
    } catch (IllegalArgumentException ex) {
      throw new IllegalArgumentException(
          "Invalid status value. Values are "
              + Arrays.stream(FlightStatus.values())
                  .map(FlightStatus::toString)
                  .collect(Collectors.joining(", ")));
    }
  }
}
