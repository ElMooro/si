"""justhodl-khalid-bases 1.0.0: starts scripts/khalid_bases/run.py on the system's own clock, once a day after the closes and the Copp switch.

Khalid, 2027-01-02: "This is my best set ups that i want you to look for in khalid engine that looks for best opportunities": years in a very tight
range, a breakout with force on heavy volume, a retest of the old top that holds.  Writes data/khalid-bases.json, which khalid.html reads first.
The job's code and tests stay in scripts/khalid_bases; aws/shared/daily_parcel.py runs the tested copy.  It starts no engine and trades nothing."""
import daily_parcel


def lambda_handler(event, context):
    return daily_parcel.start("khalid-bases", context)
