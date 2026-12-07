package bio.terra.stairctl.commands;

import bio.terra.stairctl.ConnectParams;
import bio.terra.stairctl.StairwayService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.shell.core.command.annotation.Command;
import org.springframework.shell.core.command.annotation.Option;
import org.springframework.stereotype.Component;

@Component
public class ConnectCommands {
  private final StairwayService stairwayService;
  private final Output output;

  @Autowired
  public ConnectCommands(StairwayService stairwayService, Output output) {
    this.stairwayService = stairwayService;
    this.output = output;
  }

  @Command(name = "connect", description = "Connect to a Stairway database")
  public void connect(
      @Option(shortName = 'u', longName = "username") String username,
      @Option(shortName = 'w', longName = "password") String password,
      @Option(shortName = 'd', longName = "dbname") String dbname,
      @Option(shortName = 'H', longName = "host") String host,
      @Option(shortName = 'p', longName = "port") String port) {

    ConnectParams connectParams = new ConnectParams(username, password, host, port, dbname);

    disconnectIfConnected();
    stairwayService.connectStairway(connectParams);
    output.println(
        "Connected to Stairway on database " + stairwayService.getCurrentConnectParams().dbname());
  }

  @Command(name = "disconnect", description = "Disconnect from a Stairway database")
  public void disconnect() {
    disconnectIfConnected();
  }

  @Command(name = "show connection", description = "Show the current connection")
  public void showConnection() {
    if (!stairwayService.isConnected()) {
      output.println("Not connected to a Stairway");
    } else {
      output.showConnection(stairwayService.getCurrentConnectParams());
    }
  }

  private void disconnectIfConnected() {
    if (stairwayService.isConnected()) {
      output.println(
          "Disconnecting from Stairway on database "
              + stairwayService.getCurrentConnectParams().dbname());
      stairwayService.disconnectStairway();
    }
  }
}
