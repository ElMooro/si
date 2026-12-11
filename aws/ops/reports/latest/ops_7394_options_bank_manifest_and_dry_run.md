# Options bank: the schedule declared, the keys' permission, one dry run

**Status:** success  
**Duration:** 1.9s  
**Finished:** 2026-12-11T04:01:14+00:00  

## Data

| failed_checks | keys_stored | version |
|---|---|---|
| 0 | False | 2.0.0 |

## Log
## 1. The deployed schedule manifest

- `04:01:13` deployed manifest: 347536 bytes; ends '",\n     "input": null,\n     "path": null\n    }\n   ]\n  }\n ]\n}'
- `04:01:13` sections: ['doctrine', 'generated_at', 'source', 'version', 'rules', 'schedules']; schedules 486, rules 588
- `04:01:13` layout that reproduces it byte for byte: (1, False, '')
- `04:01:13` ✅ the deployed manifest can be patched without moving anything else
- `04:01:13` ✅ the patched manifest is the deployed one plus this schedule
- `04:01:13` ✅ manifest uploaded with justhodl-options-bank-daily cron(40 21 ? * MON-FRI *); backup backups/schedule-manifest/20261211T040113Z/ in the private bucket
## 2. The role may read the keys

- `04:01:13` ✅ ssm:GetParameter on arn:aws:ssm:${Region}:${Account}:${RelativeId}: allowed
## 3. The key parameters (names only, no value is read)

- `04:01:14` /justhodl/alpaca/api-key-id: not stored yet
- `04:01:14` /justhodl/alpaca/api-secret-key: not stored yet
## 4. One dry run of SPY

- `04:01:14` ✅ the run ended without an error (none)
- `04:01:14` {"version": "2.0.0", "session": "2026-12-10", "dry_run": true, "waiting_for_keys": "Alpaca's keys are not in SSM (/justhodl/alpaca/api-key-id, /justhodl/alpaca/api-secret-key): nothing is asked or written", "kept": null, "not_kept": null, "contracts": null, "snapshots_read": null, "no_session": null, "stopped": null, "seconds": 0.1}
- `04:01:14` ✅ without keys the run asks nothing, writes nothing and says it is waiting
