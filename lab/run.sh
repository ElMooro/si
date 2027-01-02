OUT="$1"; export OUT; export PYTHONPATH="$PWD/lab:$PWD/main/aws/shared"
set -- $(cat lab/job)
case "$1" in *.sh) bash lab/$1 "${@:2}";; *) python3 -u lab/$1.py "${@:2}";; esac
