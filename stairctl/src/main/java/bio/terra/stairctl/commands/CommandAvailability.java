package bio.terra.stairctl.commands;

import bio.terra.stairctl.StairwayService;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.shell.core.command.availability.Availability;
import org.springframework.shell.core.command.availability.AvailabilityProvider;

@Configuration
public class CommandAvailability {
  public static final String CONNECTED = "connectedAvailability";

  @Bean(CONNECTED)
  public AvailabilityProvider connectedAvailability(StairwayService stairwayService) {
    return () ->
        stairwayService.isConnected()
            ? Availability.available()
            : Availability.unavailable("you are not connected");
  }
}
