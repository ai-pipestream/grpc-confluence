package ai.pipestream.confluence;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Runs {@code docker compose} on the stack that the environment names with {@code COMPOSE_FILE},
 * {@code COMPOSE_PROJECT_NAME} and {@code COMPOSE_ENV_FILES}, as {@code scripts/live-core.sh} sets them.
 */
final class ComposeStack {

    private final Map<String, String> settings = new TreeMap<>();

    /** Freezes a service: it takes connections and answers nothing. */
    void pause(String service) throws IOException, InterruptedException {
        compose("pause", service);
    }

    /** Lets a frozen service go on. */
    void unpause(String service) throws IOException, InterruptedException {
        compose("unpause", service);
    }

    /** Kills a service and starts it again; does not wait until it answers. */
    void restart(String service) throws IOException, InterruptedException {
        compose("restart", "--timeout", "0", service);
    }

    /** Waits until a service that was started is healthy. */
    void ready(String service) throws IOException, InterruptedException {
        compose("up", "--detach", "--no-deps", "--no-recreate", "--wait", "--wait-timeout", "120", service);
    }

    /**
     * Replaces the container of a service with one that has another setting, and waits until it is healthy.
     *
     * @param service the service; its data stays
     * @param variable the variable of the compose file, kept for every later call
     * @param value its value
     */
    void recreate(String service, String variable, String value) throws IOException, InterruptedException {
        settings.put(variable, value);
        compose("up", "--detach", "--no-deps", "--wait", "--wait-timeout", "120", service);
    }

    /** The lines the present container of a service has logged. */
    List<String> logs(String service) throws IOException, InterruptedException {
        return compose("logs", "--no-color", "--no-log-prefix", service).lines().toList();
    }

    /**
     * What each container of the stack uses now.
     *
     * @return a line for each container: its name, its share of the CPUs and its memory, separated by tabs
     */
    List<String> stats() throws IOException, InterruptedException {
        return compose("stats", "--no-stream", "--format", "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}").lines()
                .filter(line -> !line.isBlank()).toList();
    }

    /**
     * Runs a command in the container of a service.
     *
     * @param service the service
     * @param command the command and its arguments
     * @return what it printed
     */
    String exec(String service, String... command) throws IOException, InterruptedException {
        List<String> arguments = new ArrayList<>(List.of("exec", "-T", service));
        arguments.addAll(List.of(command));
        return compose(arguments.toArray(String[]::new));
    }

    private String compose(String... arguments) throws IOException, InterruptedException {
        List<String> command = new ArrayList<>(List.of("docker", "compose"));
        command.addAll(List.of(arguments));
        ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true);
        builder.environment().putAll(settings);
        Process process = builder.start();
        process.getOutputStream().close();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        int status = process.waitFor();
        if (status != 0) {
            throw new IOException("docker compose " + arguments[0] + " ended with " + status + ": "
                    + output.substring(Math.max(0, output.length() - 500)));
        }
        return output;
    }
}
