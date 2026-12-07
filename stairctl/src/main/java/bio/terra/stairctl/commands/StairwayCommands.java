package bio.terra.stairctl.commands;

import bio.terra.stairctl.StairwayService;
import java.util.List;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.shell.core.command.annotation.Command;
import org.springframework.stereotype.Component;

@Component
public class StairwayCommands {
  private final StairwayService stairwayService;
  private final Output output;

  @Autowired
  public StairwayCommands(StairwayService stairwayService, Output output) {
    this.stairwayService = stairwayService;
    this.output = output;
  }

  @Command(
      name = "list stairways",
      description = "List stairway instances",
      availabilityProvider = CommandAvailability.CONNECTED)
  public void listStairways() {
    try {
      List<String> stairwayList = stairwayService.getControl().listStairways();
      output.stairwayList(stairwayList);
    } catch (Exception ex) {
      output.error("List stairways failed: ", ex);
    }
  }
}
