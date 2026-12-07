package bio.terra.stairctl;

import org.jline.terminal.Terminal;
import org.jline.utils.AttributedString;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.shell.core.NonInteractiveShellRunner;
import org.springframework.shell.core.ShellRunner;
import org.springframework.shell.core.command.CommandParser;
import org.springframework.shell.core.command.CommandRegistry;
import org.springframework.shell.jline.PromptProvider;

@SpringBootApplication
public class Application {

  public static void main(String[] args) {
    SpringApplication.run(Application.class, args);
  }

  @Bean
  public PromptProvider stairtoolPromptProvider() {
    return () -> new AttributedString("stairctl> ");
  }

  // Spring Shell 4's interactive runner ignores command-line arguments. Replace its default
  // runner so that `stairctl <command>` and `stairctl @<script-file>` run non-interactively,
  // as they did with Spring Shell 3, and no arguments starts the interactive shell.
  @Bean
  public ApplicationRunner springShellApplicationRunner(
      ShellRunner interactiveRunner,
      CommandParser commandParser,
      CommandRegistry commandRegistry,
      Terminal terminal) {
    return args -> {
      String[] sourceArgs = args.getSourceArgs();
      if (sourceArgs.length == 0) {
        interactiveRunner.run(sourceArgs);
      } else {
        new NonInteractiveShellRunner(commandParser, commandRegistry, terminal.writer())
            .run(sourceArgs);
        terminal.writer().flush();
      }
    };
  }
}
