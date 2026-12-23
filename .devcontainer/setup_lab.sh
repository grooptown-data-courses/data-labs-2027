#!/usr/bin/env bash
# Set up one lab in a GitHub Codespace made with the DEFAULT configuration (#1477, fix-900).
#   bash .devcontainer/setup_lab.sh <lab folder>     e.g. bash .devcontainer/setup_lab.sh kafka-lab-velib-2027
#   bash .devcontainer/setup_lab.sh                  = the list of labs
# It runs what the lab's own configuration (.devcontainer/<lab>/devcontainer.json) runs when the codespace is
# created, from the lab folder. Written by scripts/export_student_repo.py: do not edit by hand.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HELLO="$HOME/.lab-hello.sh"

hello() {
  echo ""
  echo "Course labs 2027: this codespace has the tools of every lab (Python 3.12, Java 21, Docker), no lab installed yet."
  echo "Set up your lab with ONE command (the list of labs: bash .devcontainer/setup_lab.sh):"
  echo "    cd $ROOT"
  echo "    bash .devcontainer/setup_lab.sh <lab folder>"
  echo ""
}

case "${1:-}" in
  --install-hello)
    # postCreateCommand of the default configuration: show the message above in every new terminal, until a lab is set up
    { echo "[ -f \"$HOME/.lab-setup-done\" ] || bash \"$ROOT/.devcontainer/setup_lab.sh\" --hello"; } > "$HELLO"
    for rc in "$HOME/.bashrc" "$HOME/.zshrc"; do
      grep -qs "lab-hello.sh" "$rc" || echo "[ -f \"$HELLO\" ] && . \"$HELLO\"" >> "$rc"
    done
    exit 0 ;;
  --hello) hello; exit 0 ;;
  ""|-h|--help|--list)
    hello
    echo "Labs:"
    echo '  pyspark-lab                  Rodez D1'
    echo '  kafka-lab-velib-2027         Rodez D2, ISEP'
    echo '  structured-streaming-lab     Rodez D2'
    echo '  dbt-lab-2027                 Rodez D2, Telecom 25/01, ISEP S13'
    echo '  lakehouse-lab-2027           Telecom homework, Rodez D1, ISEP self-study'
    echo '  elk-lab-2027                 Telecom 26/01, ISEP S12'
    echo '  airflow-velib-2027           Telecom 22/01, ISEP S11'
    echo '  mongodb-lab-2027             ISEP S9'
    echo '  neo4j-lab-2027               ISEP S14'
    echo '  cassandra-demo-2027          ISEP (optional take-home)'
    echo '  spark-python-2027            ISEP S13'
    echo '  relational-labs-2027         ISEP S1-7'
    echo '  jdbc-lab                     ISEP S7'
    echo '  agentic-ai-2027              Telecom / Rodez (optional)'
    exit 0 ;;
  pyspark-lab)
    cd "$ROOT/pyspark-lab" || exit 1
    echo "Setting up pyspark-lab (a few minutes the first time)..."
    cd student && python3 -m venv .venv && .venv/bin/python -m pip install -q --upgrade pip && .venv/bin/python -m pip install -q -r requirements.txt && { [ -d data/raw ] || [ ! -f velib-lab-data.zip ] || python3 -m zipfile -e velib-lab-data.zip data; } || { echo "SETUP FAILED: read the message above, then run this script again."; exit 1; }
    VENV=student
    CHECK='python check_env.py -> All good'
    ;;
  kafka-lab-velib-2027)
    cd "$ROOT/kafka-lab-velib-2027" || exit 1
    echo "Setting up kafka-lab-velib-2027 (a few minutes the first time)..."
    python3 -m venv student/.venv && student/.venv/bin/python -m pip install -q --upgrade pip && student/.venv/bin/python -m pip install -q -r student/requirements.txt && { [ ! -d ../structured-streaming-lab/student ] || (cd ../structured-streaming-lab/student && python3 -m venv .venv && .venv/bin/python -m pip install -q -r requirements.txt); } && (cd student && { [ -d data/raw ] || [ ! -f velib-lab-data.zip ] || python3 -m zipfile -e velib-lab-data.zip data; }) || { echo "SETUP FAILED: read the message above, then run this script again."; exit 1; }
    VENV=student
    CHECK='python check_env.py -> READY (progress: python check.py)'
    ;;
  structured-streaming-lab)
    cd "$ROOT/structured-streaming-lab" || exit 1
    echo "Setting up structured-streaming-lab (a few minutes the first time)..."
    cd student && python3 -m venv .venv && .venv/bin/python -m pip install -q --upgrade pip && .venv/bin/python -m pip install -q -r requirements.txt && { [ -d data/raw ] || [ ! -f velib-lab-data.zip ] || python3 -m zipfile -e velib-lab-data.zip data; } && { [ ! -d ../../kafka-lab-velib-2027 ] || (cd ../../kafka-lab-velib-2027 && python3 -m venv .venv && .venv/bin/python -m pip install -q -r requirements.txt); } || { echo "SETUP FAILED: read the message above, then run this script again."; exit 1; }
    VENV=student
    CHECK='python fill_topic.py; python check_env.py -> All good (progress: python check_results.py)'
    ;;
  dbt-lab-2027)
    cd "$ROOT/dbt-lab-2027" || exit 1
    echo "Setting up dbt-lab-2027 (a few minutes the first time)..."
    cd student && python3 -m venv .venv && .venv/bin/python -m pip install -q --upgrade pip && .venv/bin/python -m pip install -q -r requirements.txt || { echo "SETUP FAILED: read the message above, then run this script again."; exit 1; }
    VENV=student
    CHECK='python check_env.py -> READY (progress: python check.py)'
    ;;
  lakehouse-lab-2027)
    cd "$ROOT/lakehouse-lab-2027" || exit 1
    echo "Setting up lakehouse-lab-2027 (a few minutes the first time)..."
    { [ -d student/data/raw ] || [ ! -f dataset/velib-lab-data.zip ] || python3 -m zipfile -e dataset/velib-lab-data.zip student/data; } || { echo "SETUP FAILED: read the message above, then run this script again."; exit 1; }
    VENV=''
    CHECK='python3 tools/check_setup.py -> READY'
    ;;
  elk-lab-2027)
    cd "$ROOT/elk-lab-2027" || exit 1
    echo "Setting up elk-lab-2027 (a few minutes the first time)..."
    python3 -m venv .venv && .venv/bin/python -m pip install -q --upgrade pip && .venv/bin/python -m pip install -q 'elasticsearch>=9.5,<10' || { echo "SETUP FAILED: read the message above, then run this script again."; exit 1; }
    VENV=.
    CHECK='python tools/check_env.py --python (before pip), then python tools/check_env.py -> READY'
    ;;
  airflow-velib-2027)
    cd "$ROOT/airflow-velib-2027" || exit 1
    echo "Setting up airflow-velib-2027 (a few minutes the first time)..."
    true || { echo "SETUP FAILED: read the message above, then run this script again."; exit 1; }
    VENV=''
    CHECK='cd student; python3 check_env.py -> READY (progress: python3 check.py)'
    ;;
  mongodb-lab-2027)
    cd "$ROOT/mongodb-lab-2027" || exit 1
    echo "Setting up mongodb-lab-2027 (a few minutes the first time)..."
    { [ -d data/raw ] || [ ! -f velib-lab-data.zip ] || python3 -m zipfile -e velib-lab-data.zip data; } || { echo "SETUP FAILED: read the message above, then run this script again."; exit 1; }
    VENV=''
    CHECK='python3 tools/check_env.py -> All good'
    ;;
  neo4j-lab-2027)
    cd "$ROOT/neo4j-lab-2027" || exit 1
    echo "Setting up neo4j-lab-2027 (a few minutes the first time)..."
    python3 -m venv .venv && .venv/bin/python -m pip install -q --upgrade pip && .venv/bin/python -m pip install -q -r student/requirements.txt || { echo "SETUP FAILED: read the message above, then run this script again."; exit 1; }
    VENV=.
    CHECK='python tools/check_env.py -> Ready for the lab.'
    ;;
  cassandra-demo-2027)
    cd "$ROOT/cassandra-demo-2027" || exit 1
    echo "Setting up cassandra-demo-2027 (a few minutes the first time)..."
    true || { echo "SETUP FAILED: read the message above, then run this script again."; exit 1; }
    VENV=''
    CHECK='python3 check_env.py --cluster'
    ;;
  spark-python-2027)
    cd "$ROOT/spark-python-2027" || exit 1
    echo "Setting up spark-python-2027 (a few minutes the first time)..."
    cd student && python3 -m venv .venv && .venv/bin/python -m pip install -q --upgrade pip && .venv/bin/python -m pip install -q -r requirements.txt && { [ -d data/datalake ] || [ ! -f ../dataset/velib-formatted-lake.zip ] || python3 -m zipfile -e ../dataset/velib-formatted-lake.zip data; } || { echo "SETUP FAILED: read the message above, then run this script again."; exit 1; }
    VENV=student
    CHECK='python tools/check_env.py -> READY'
    ;;
  relational-labs-2027)
    cd "$ROOT/relational-labs-2027" || exit 1
    echo "Setting up relational-labs-2027 (a few minutes the first time)..."
    true || { echo "SETUP FAILED: read the message above, then run this script again."; exit 1; }
    VENV=''
    CHECK='python3 tools/check_env.py -> READY for Lab 1 (progress: python3 tools/check.py --lab 1)'
    ;;
  jdbc-lab)
    cd "$ROOT/jdbc-lab" || exit 1
    echo "Setting up jdbc-lab (a few minutes the first time)..."
    true || { echo "SETUP FAILED: read the message above, then run this script again."; exit 1; }
    VENV=''
    CHECK='docker compose up -d --wait; java -version (21); progress: python3 tools/check.py'
    ;;
  agentic-ai-2027)
    cd "$ROOT/agentic-ai-2027" || exit 1
    echo "Setting up agentic-ai-2027 (a few minutes the first time)..."
    cd student/kit && python3 -m venv .venv && .venv/bin/python -m pip install -q --upgrade pip && .venv/bin/python -m pip install -q -r requirements.txt && .venv/bin/python data/make_offline_db.py || { echo "SETUP FAILED: read the message above, then run this script again."; exit 1; }
    VENV=student/kit
    CHECK='pytest -q'
    ;;
  *) echo "Unknown lab: $1"; bash "$0" --list; exit 2 ;;
esac

touch "$HOME/.lab-setup-done"
echo ""
echo "READY to work on $1. Next commands:"
if [ -n "$VENV" ] && [ "$VENV" != "?" ]; then
  echo "    cd $ROOT/$1/$VENV"
  echo "    source .venv/bin/activate"
else
  echo "    cd $ROOT/$1"
fi
echo "Then the lab's check: $CHECK"
