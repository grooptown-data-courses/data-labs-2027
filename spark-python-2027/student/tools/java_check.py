"""Called by every lab script just before it starts Spark. You do not need to edit this file.

Spark 4 needs Java 17 or newer. An older active Java fails with a long stack trace (`UnsupportedClassVersionError`,
`JAVA_GATEWAY_EXITED`). need_java() checks first, with find_java.py (the same file as in the Rodez PySpark lab):
  - active Java 17+            -> nothing to do;
  - older, but a JDK 17+ is installed -> JAVA_HOME points at it for this script only (one [lab] line with the
                                  `export JAVA_HOME=...` line that makes it permanent in your terminal);
  - no JDK 17+ on this machine  -> stops with one clear message and the install command of your system.
python tools/check_env.py tells you when it is fine.
"""
import os
import sys

from find_java import install_hint, use_good_java

MINIMUM = 17


def need_java(minimum: int = MINIMUM) -> None:
    # Started by spark-submit (tools/run_job.py): Java is already running, it was chosen before this Python started.
    if os.environ.get("PYSPARK_GATEWAY_PORT"):
        return
    major = use_good_java(minimum)
    if not major or major < minimum:
        sys.exit(f"[lab] Spark needs Java {minimum} or newer; this machine has "
                 f"{'Java ' + str(major) if major else 'no Java'} and no JDK {minimum}+ was found.\n"
                 f"      Install one: {install_hint()}\n"
                 f"      python tools/check_env.py tells you when it is fine.")
