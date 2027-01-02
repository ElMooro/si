"""justhodl-boom-signs 1.0.0: starts scripts/boom_signs/run.py on the system's own clock, once a day.

Khalid wants everything to update by itself and smoothly; GitHub's timers start hours late, so EventBridge Scheduler starts the job now and GitHub's
timer (boom-signs.yml) is only the spare.  The job's code, its sources and its tests stay where they were; aws/shared/daily_parcel.py runs the tested
copy.  It starts no engine."""
import daily_parcel


def lambda_handler(event, context):
    return daily_parcel.start("boom-signs", context)
