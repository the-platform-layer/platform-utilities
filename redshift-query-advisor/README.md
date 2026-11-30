# Redshift query advisor (demo)

A runaway query trips a Redshift query monitoring rule. Redshift moves it to a slow queue, then aborts it. Within about
a minute, a small Lambda reads what Redshift already recorded about that query, asks a model on Amazon Bedrock for a fix,
checks the fix with EXPLAIN, emails it, and writes it to a table in Redshift.

This is for demos and test clusters, not production.

## How it works
| Step | What does it |
|---|---|
| Flag and act | WLM query monitoring rules in `wlm.json`: a nested loop join over 1M rows hops to `pl_demo_slow`; there, spilling over 10,000 blocks or running past 45 s aborts |
| Evidence | System tables: `STL_WLM_RULE_ACTION`, `STL_QUERY`, `STL_QUERYTEXT`, `STL_ALERT_EVENT_LOG`, `SVL_QUERY_METRICS_SUMMARY`, `STL_EXPLAIN`, `SVV_TABLE_INFO`, `SVV_COLUMNS` |
| Read it | Redshift Data API with temporary credentials for the database user `pl_demo_advisor` (no password, no VPC) |
| Suggest | Bedrock Converse, default `us.anthropic.claude-sonnet-4-6` |
| Check | `EXPLAIN` on the suggested query (it is never run): is the nested loop gone? |
| Notify and store | SNS email; a Slack card through Amazon Q Developer in chat applications (optional); a row in `pl_demo.advice` |
| Schedule | EventBridge rule, every minute |

## What it creates (all named pl-demo- / pl_demo)
- IAM roles `pl-demo-advisor-cluster-role` (read the TICKIT sample from S3) and `pl-demo-advisor-role` (the Lambda)
- Parameter group `pl-demo-qmr` and single-node cluster `pl-demo-advisor` (rg.large, admin password managed by Redshift)
- TICKIT `sales` and `listing`, group `pl_demo_analysts` with user `analyst_1`, user `pl_demo_advisor`, table `pl_demo.advice`
- SNS topics `pl-demo-query-advice` (email) and `pl-demo-query-advice-slack`, role `pl-demo-chatbot-role` and the Slack channel link (if Slack is used)
- Lambda `pl-demo-query-advisor`, EventBridge rule `pl-demo-advisor-every-minute`

## Use it
The AWS key is read from an env file (`.env` here, the folder above, or `$ADVISOR_ENV_FILE`) as
`<VAR>_ACCESS_KEY_ID` / `<VAR>_SECRET_ACCESS_KEY`, where `VAR` is `$ADVISOR_AWS_KEY_VAR` (default `AWS_DEMO_5930`).
`aws.py` never prints the key and refuses any change that doesn't name a pl-demo resource. Region: `$ADVISOR_REGION` (default us-east-1).

```bash
python3 setup.py --email you@example.com      # about 15 minutes the first time; safe to run again
python3 rsql.py analyst_1 -f sql/bad_query.sql  # the runaway query: hops, then is aborted at 45 s
python3 rsql.py awsuser "select query_id, rules, fix_plan_ok, what_went_wrong from pl_demo.advice"
python3 cleanup.py --pause                      # between sessions (storage is still billed)
python3 cleanup.py                              # delete everything
```
Changing `wlm.json` needs a cluster reboot; `setup.py` says when.

### Slack (optional)
1. In the AWS console, open Amazon Q Developer in chat applications, choose Slack, and authorise your workspace (once per account).
2. Copy the workspace ID (starts with T) from that page and the channel ID (starts with C) from the channel's details in Slack.
3. `python3 setup.py --email you@example.com --slack-team-id T... --slack-channel-id C...`
4. In the channel: `/invite @Amazon Q`.

The channel gets a card per rule hit: who ran it and when, what each rule did (hop, abort) and in which queue, the query,
the problem, what the model found in the evidence, the recommended query with its EXPLAIN check, why it works, table changes,
and what stopping the query saved. Times use `--timezone` (default UTC, e.g. `--timezone Australia/Melbourne`). The email has the same.
Its guardrail is `AWSDenyAll`, so nobody can run AWS commands from the channel; it only receives notifications.

## Notes
- The model must be enabled on Bedrock in the account and region (Anthropic models need the one-time use case form).
- `analyst_1` has no password. In Query Editor v2, connect with "Temporary credentials" and that user name.
- Cost: the cluster is billed per hour while it runs. Bedrock is about 1,000 tokens per suggestion.
