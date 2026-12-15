"""Offline checks that CI's Gradle steps resolve through the Central mirror.

Maven Central answers GitHub-hosted runners with HTTP 429 at times, and a
cold Gradle cache asks it for every artifact. The build of 19c5d3c on main
(run 49534889518) failed so: "Could not resolve
com.google.gradle:osdetector-gradle-plugin:1.7.3 ... Received status code 429".
gradle/central-mirror.init.gradle puts Google's mirror of Central first, and
each ./gradlew step of ci.yml has to pass it.
"""
import pathlib
import re
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent
CI = ROOT / ".github" / "workflows" / "ci.yml"
INIT = ROOT / "gradle" / "central-mirror.init.gradle"
INIT_ARG = "-I gradle/central-mirror.init.gradle"
MIRROR = "https://maven-central.storage-download.googleapis.com/maven2/"


def gradle_commands(text):
    """Each ./gradlew command line of the workflow, with its continuation lines."""
    commands = []
    lines = text.splitlines()
    for i, line in enumerate(lines):
        if "./gradlew" not in line:
            continue
        command = line
        j = i
        while command.rstrip().endswith("\\") and j + 1 < len(lines):
            j += 1
            command = command.rstrip()[:-1] + " " + lines[j].strip()
        commands.append(command.strip())
    return commands


class CentralMirrorTest(unittest.TestCase):

    def test_every_gradle_step_in_ci_passes_the_mirror(self):
        commands = gradle_commands(CI.read_text())
        self.assertTrue(commands, "ci.yml runs no ./gradlew step")
        for command in commands:
            self.assertRegex(command, r"\./gradlew\b.*" + re.escape(INIT_ARG) + r"(\s|$)", command)

    def test_the_mirror_comes_first_for_plugins_and_dependencies(self):
        script = INIT.read_text()
        self.assertIn(f"url = '{MIRROR}'", script)
        body = script.split("gradle.beforeSettings", 1)[1]
        plugins = body.index("mirror(settings.pluginManagement.repositories)")
        portal = body.index("settings.pluginManagement.repositories.gradlePluginPortal()")
        dependencies = body.index("mirror(settings.dependencyResolutionManagement.repositories)")
        self.assertLess(plugins, portal, "the mirror must come before the plugin portal")
        self.assertGreater(dependencies, 0)

    def test_no_build_declares_its_own_plugin_repositories(self):
        # The init script adds the portal back after the mirror; a build that
        # declared plugin repositories itself would list the portal twice.
        for settings in [ROOT / "settings.gradle.kts"]:
            self.assertNotRegex(settings.read_text(), r"pluginManagement\s*\{[^}]*repositories")

    def test_the_parser_joins_continuation_lines(self):
        text = "run: |\n  ./gradlew --no-daemon \\\n    -I gradle/central-mirror.init.gradle build\n"
        self.assertEqual(
            gradle_commands(text),
            ["./gradlew --no-daemon  -I gradle/central-mirror.init.gradle build"],
        )


if __name__ == "__main__":
    unittest.main()
