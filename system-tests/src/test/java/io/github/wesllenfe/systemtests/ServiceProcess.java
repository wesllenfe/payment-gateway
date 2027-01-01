package io.github.wesllenfe.systemtests;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

final class ServiceProcess {

    private final String name;
    private final Path jar;
    private final List<String> arguments;
    private final String readyLine;
    private final Path workDirectory;
    private Process process;
    private Path log;
    private int starts;

    ServiceProcess(String name, Path jar, List<String> arguments, String readyLine, Path workDirectory) {
        this.name = name;
        this.jar = jar;
        this.arguments = List.copyOf(arguments);
        this.readyLine = readyLine;
        this.workDirectory = workDirectory;
    }

    void start() throws IOException, InterruptedException {
        if (!Files.isRegularFile(jar)) {
            throw new IllegalStateException(jar + " not found; run the build through the package phase");
        }
        Path directory = Files.createDirectories(workDirectory.resolve(name));
        log = directory.resolve(name + "-" + (++starts) + ".log");
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        command.add("-jar");
        command.add(jar.toAbsolutePath().toString());
        command.addAll(arguments);
        process = new ProcessBuilder(command)
            .directory(directory.toFile())
            .redirectErrorStream(true)
            .redirectOutput(log.toFile())
            .start();
        waitUntilReady(Duration.ofSeconds(120));
    }

    void kill() throws InterruptedException {
        if (process != null && process.isAlive()) {
            process.destroyForcibly();
            process.waitFor();
        }
    }

    boolean isAlive() {
        return process != null && process.isAlive();
    }

    String output() throws IOException {
        return log == null ? "" : Files.readString(log, StandardCharsets.UTF_8);
    }

    private void waitUntilReady(Duration timeout) throws IOException, InterruptedException {
        Instant deadline = Instant.now().plus(timeout);
        while (Instant.now().isBefore(deadline)) {
            if (!process.isAlive()) {
                throw new IllegalStateException(name + " exited with " + process.exitValue() + ":\n" + tail());
            }
            if (output().contains(readyLine)) {
                return;
            }
            Thread.sleep(200);
        }
        kill();
        throw new IllegalStateException(name + " did not log '" + readyLine + "' in " + timeout + ":\n" + tail());
    }

    private String tail() throws IOException {
        String output = output();
        return output.substring(Math.max(0, output.length() - 4000));
    }
}
