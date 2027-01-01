cd "$GITHUB_WORKSPACE" && PYTHONUNBUFFERED=1 python3 "lab/$(cat lab/job)" "$1"
