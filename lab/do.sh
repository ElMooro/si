export WIDE=1100
case $PART in
 [0-5]) python3 lab/survey.py lab/b4.txt $PART 4 "$1";;
 *) python3 lab/survey.py lab/b4.txt $((PART-6)) 3 "$1" phone;;
esac
