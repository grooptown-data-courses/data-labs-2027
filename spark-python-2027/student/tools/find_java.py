"""Which Java will Spark use, and is there a better one on this machine?  You do not need to edit this file.

Spark starts Java from $JAVA_HOME/bin/java when JAVA_HOME is set, otherwise the first `java` of the PATH.
PySpark 4 needs Java 17 or newer: an older one fails with `UnsupportedClassVersionError ... class file version 61.0`
and `JAVA_GATEWAY_EXITED`. This module finds the active Java and looks for a JDK 17+ already installed
(macOS /usr/libexec/java_home and /Library/Java, Homebrew openjdk@17/@21, Linux/WSL /usr/lib/jvm, SDKMAN, Windows
Program Files), without installing anything.
    python find_java.py      prints what it finds
"""
import glob
import os
import platform
import re
import shutil
import subprocess
from pathlib import Path

EXE = "java.exe" if os.name == "nt" else "java"


def java_version(java):
    """Major version of a java executable (8 for "1.8.0_292", 17 for "17.0.13"), or None if it does not run."""
    try:
        out = subprocess.run([str(java), "-version"], capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.SubprocessError):
        return None
    m = re.search(r'version "(\d+)(?:\.(\d+))?', out.stderr + out.stdout)
    if not m:
        return None
    major = int(m.group(1))
    return int(m.group(2) or 0) if major == 1 else major


def active_java():
    """(path or None, major or None, how) of the Java that Spark would start."""
    home = os.environ.get("JAVA_HOME")
    if home:
        java = Path(home) / "bin" / EXE
        return (str(java), java_version(java), "JAVA_HOME") if java.exists() else (str(java), None, "JAVA_HOME")
    java = shutil.which("java")
    if not java:
        return None, None, "PATH"
    if platform.system() == "Darwin" and java == "/usr/bin/java":
        # macOS stub: with no JDK at all it prints a dialog text instead of a version
        if subprocess.run(["/usr/libexec/java_home"], capture_output=True).returncode != 0:
            return None, None, "PATH"
    return java, java_version(java), "PATH"


def _candidate_homes():
    homes = []
    system = platform.system()
    if system == "Darwin":
        try:
            out = subprocess.run(["/usr/libexec/java_home", "-v", "17+"], capture_output=True, text=True, timeout=30)
            if out.returncode == 0 and out.stdout.strip():
                homes.append(out.stdout.strip())
        except (OSError, subprocess.SubprocessError):
            pass
        homes += glob.glob("/Library/Java/JavaVirtualMachines/*/Contents/Home")
        homes += glob.glob(os.path.expanduser("~/Library/Java/JavaVirtualMachines/*/Contents/Home"))
        for prefix in ("/opt/homebrew", "/usr/local"):          # Homebrew (Apple Silicon, Intel): keg-only JDKs
            homes += glob.glob(f"{prefix}/opt/openjdk*/libexec/openjdk.jdk/Contents/Home")
    elif system == "Windows":
        for root in (os.environ.get("ProgramFiles", r"C:\Program Files"), os.environ.get("ProgramW6432", "")):
            if root:
                for vendor in ("Eclipse Adoptium", "Java", "Microsoft", "Zulu", "Amazon Corretto", "BellSoft"):
                    homes += glob.glob(os.path.join(root, vendor, "*"))
    else:                                                       # Linux, WSL
        homes += sorted(glob.glob("/usr/lib/jvm/*"), key=os.path.islink)   # java-17-openjdk-amd64 before its aliases
        homes += glob.glob("/home/linuxbrew/.linuxbrew/opt/openjdk*/libexec")
    homes += glob.glob(os.path.expanduser("~/.sdkman/candidates/java/*"))
    seen, unique = set(), []
    for h in homes:
        real = os.path.realpath(h)                  # dedupe on the real path, but keep the stable one to print
        if real not in seen and os.path.exists(os.path.join(real, "bin", EXE)):   # (Homebrew opt/, not Cellar/1.2.3)
            seen.add(real)
            unique.append(h)
    return unique


def find_jdk(min_major=17):
    """(home, major) of an installed Java >= min_major, preferring 17, then 21, then the newest; or (None, None)."""
    found = []
    for home in _candidate_homes():
        v = java_version(Path(home) / "bin" / EXE)
        if v and v >= min_major:
            found.append((home, v))
    if not found:
        return None, None
    found.sort(key=lambda hv: (hv[1] not in (17, 21), hv[1] != 17, -hv[1]))
    return found[0]


def export_line(home):
    """The line to copy in the terminal so that Spark uses this JDK."""
    if os.name == "nt":
        return f'$env:JAVA_HOME = "{home}"'
    return f'export JAVA_HOME="{home}"'


def install_hint():
    system = platform.system()
    if system == "Darwin":
        return "brew install openjdk@17   (or the Temurin 17 installer from https://adoptium.net), then run this again"
    if system == "Windows":
        return "winget install EclipseAdoptium.Temurin.17.JDK   (or https://adoptium.net), reopen the terminal"
    return "sudo apt install openjdk-17-jdk-headless   (Ubuntu/Debian/WSL), then run this again"


def use_good_java(min_major=17, quiet=False):
    """Called by common.get_spark(): if the active Java is too old but a JDK 17+ is installed, point JAVA_HOME at it
    for this script only (one line printed). Returns the major version Spark will use (or None)."""
    _, major, _ = active_java()
    if major and major >= min_major:
        return major
    home, v = find_jdk(min_major)
    if home:
        os.environ["JAVA_HOME"] = home
        if not quiet:
            print(f"[lab] Your active Java is {major or 'missing'}; Spark needs {min_major}+: this script uses Java {v} "
                  f"from {home}. (Make it permanent: {export_line(home)})")
        return v
    return major


if __name__ == "__main__":
    path, major, how = active_java()
    print(f"Active Java (from {how}): {path or 'none'} -> version {major or '?'}")
    home, v = find_jdk()
    print(f"JDK 17+ on this machine: {home} (Java {v})" if home else f"No JDK 17+ found. Install one: {install_hint()}")
    if home and not (major and major >= 17):
        print("Copy this line in your terminal:  " + export_line(home))
