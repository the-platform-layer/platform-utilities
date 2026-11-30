"""pl-demo-query-advisor: turns Redshift query monitoring rule hits into an AI suggestion.

Every minute: find queries that a pl_demo_* rule acted on and that have finished, read what Redshift
already recorded about each one, ask Bedrock for a fix, check the fix with EXPLAIN, email it, post it to Slack
(through Amazon Q Developer in chat applications, when SLACK_TOPIC_ARN is set) and store it.
"""
import json, os, re, time
import boto3

CLUSTER = os.environ['CLUSTER_ID']
DB = os.environ.get('DATABASE', 'dev')
DB_USER = os.environ.get('DB_USER', 'pl_demo_advisor')
MODEL = os.environ.get('MODEL_ID', 'us.anthropic.claude-sonnet-4-6')
TOPIC = os.environ['TOPIC_ARN']
SLACK_TOPIC = os.environ.get('SLACK_TOPIC_ARN', '')
MAX_PER_RUN = int(os.environ.get('MAX_PER_RUN', '3'))
TZ = os.environ.get('DISPLAY_TZ', 'UTC')
if not re.match(r'^[A-Za-z_/+-]+$', TZ):
    TZ = 'UTC'
TZ_LABEL = 'UTC' if TZ == 'UTC' else TZ.split('/')[-1].replace('_', ' ') + ' time'

rsd = boto3.client('redshift-data')
bedrock = boto3.client('bedrock-runtime')
sns = boto3.client('sns')

SYSTEM = ("You review Amazon Redshift queries that tripped a query monitoring rule. Use only the evidence given: "
          "do not invent tables or columns. Give two things: the query fix that removes the problem, and separately "
          "any table design changes (distribution style, sort keys, statistics) that the evidence supports for this "
          "join pattern, even if the query fix alone is enough. Table changes must be runnable Redshift SQL "
          "(ALTER TABLE, ANALYZE, VACUUM), or an empty list if the evidence supports none.")
ASK = ('Answer only with JSON: {"what_went_wrong": one sentence, '
       '"found": three short findings from the evidence (under 20 words each), each naming the number or plan step it comes from, '
       '"fix_sql": the rewritten query, "table_changes": list of SQL statements (may be empty), '
       '"why": two or three sentences on why the fix and the table changes work, '
       '"effect": one or two plain sentences (under 45 words) on what letting it run would have done to the cluster and '
       'what stopping it saved; no plan cost units, "confidence": "high"|"medium"|"low"}')


def sql(text, params=None):
    kw = dict(ClusterIdentifier=CLUSTER, Database=DB, DbUser=DB_USER, Sql=text)
    if params:
        kw['Parameters'] = [{'name': k, 'value': (str(v) if v not in (None, '') else ' ')} for k, v in params.items()]  # Data API refuses empty values
    sid = rsd.execute_statement(**kw)['Id']
    while True:
        d = rsd.describe_statement(Id=sid)
        if d['Status'] in ('FINISHED', 'FAILED', 'ABORTED'):
            break
        time.sleep(0.4)
    if d['Status'] != 'FINISHED':
        raise RuntimeError(f"{d['Status']}: {d.get('Error')} :: {text[:200]}")
    if not d.get('HasResultSet'):
        return []
    res = rsd.get_statement_result(Id=sid)
    cols = [c['name'] for c in res['ColumnMetadata']]
    rows = []
    for rec in res['Records']:
        rows.append({c: (None if f.get('isNull') else next(iter(f.values()))) for c, f in zip(cols, rec)})
    return rows


def new_hits():
    last = sql("select coalesce(max(query_id), 0) as q from pl_demo.advice")[0]['q']
    # one row per query: every pl_demo rule that fired, the last action, and only once the query has finished
    return sql(f"""
        select r.query, listagg(distinct trim(r.rule), ', ') as rules,
               max(trim(r.action)) as last_action, max(q.aborted) as aborted, max(trim(u.usename)) as username
        from stl_wlm_rule_action r
        join stl_query q on q.query = r.query
        left join pg_user u on u.usesysid = q.userid
        where r.query > {int(last)} and trim(r.rule) like 'pl_demo%'
        group by r.query order by r.query limit {MAX_PER_RUN}""")


def strip_tags(s):
    """Drop leading /* ... */ comments, e.g. the id Query Editor v2 puts in front of every query."""
    s = (s or '').strip()
    while s.startswith('/*') and '*/' in s:
        s = s[s.index('*/') + 2:].strip()
    return s


def evidence(qid):
    qid = int(qid)
    text = ''.join(r['text'] or '' for r in sql(
        f"select text from stl_querytext where query = {qid} order by sequence"))
    text = strip_tags(text.replace('\\n', '\n'))
    alerts = sql(f"select distinct trim(event) as event, trim(solution) as solution from stl_alert_event_log where query = {qid}")
    metrics = sql(f"""select query_execution_time, query_cpu_time, scan_row_count, join_row_count,
                       nested_loop_join_row_count, query_temp_blocks_to_disk, return_row_count, spectrum_scan_size_mb
                    from svl_query_metrics_summary where query = {qid}""")
    plan = [r['plannode'] for r in sql(
        f"select trim(plannode) as plannode from stl_explain where query = {qid} order by nodeid, parentid")]
    tables = sql(f"""select "table", diststyle, sortkey1, tbl_rows, stats_off, unsorted, skew_rows
                   from svv_table_info where table_id in
                   (select distinct tbl from stl_scan where query = {qid} and type = 2)""")
    cols = sql(f"""select table_name, column_name, data_type from svv_columns
                 where table_schema = 'public' and table_name in
                 (select trim("table") from svv_table_info where table_id in
                   (select distinct tbl from stl_scan where query = {qid} and type = 2))
                 order by table_name, ordinal_position""")
    if not plan and re.match(r'(?is)^\s*(select|with)\b', text):
        plan = [r[next(iter(r))] for r in sql('explain ' + text.rstrip(';'))]
    run = sql(f"""select to_char(convert_timezone('{TZ}', starttime), 'YYYY-MM-DD') as day,
                     to_char(convert_timezone('{TZ}', starttime), 'HH24:MI:SS') as started,
                     to_char(convert_timezone('{TZ}', endtime), 'HH24:MI:SS') as ended,
                     round(datediff(ms, starttime, endtime) / 1000.0, 1) as secs
                  from stl_query where query = {qid}""")
    timeline = sql(f"""select trim(rule) as rule_name, trim(action) as act, service_class,
                       to_char(convert_timezone('{TZ}', recordtime), 'HH24:MI:SS') as at
                       from stl_wlm_rule_action where query = {qid} order by recordtime""")
    try:  # queue names live on the compute side, so they can't be joined to the STL table
        names = {str(x['service_class']): x['n'] for x in sql(
            "select service_class, trim(name) as n from stv_wlm_service_class_config where service_class >= 6")}
    except Exception:
        names = {}
    for x in timeline:
        x['queue'] = names.get(str(x['service_class']))
    return dict(sql=text, alerts=alerts, metrics=metrics[0] if metrics else {}, plan=plan, tables=tables, columns=cols,
                run=run[0] if run else {}, timeline=timeline)


def planned_rows(plan):
    """The largest row estimate in an EXPLAIN (the join, not the LIMIT on top)."""
    rows = [int(x) for x in re.findall(r'rows=(\d+)', plan if isinstance(plan, str) else '\n'.join(plan or []))]
    return max(rows) if rows else None


def n(x):
    try:
        return f'{int(float(x)):,}'
    except (TypeError, ValueError):
        return '-'


def report(hit, ev, a, ok, fix_plan, said, changes, md):
    """The message, for Slack (md=True, Slack markdown) or email (plain text)."""
    b = (lambda t: f'*{t}*') if md else (lambda t: t.upper())
    code = (lambda t: '```' + t + '```') if md else (lambda t: t)
    tick = (lambda t: f'`{t}`') if md else (lambda t: t)
    m, r = ev['metrics'], ev['run']
    what = 'stopped' if hit['aborted'] else hit['last_action']
    steps = []
    tl = ev['timeline']
    for i, x in enumerate(tl):
        q, nxt = x.get('queue'), (tl[i + 1].get('queue') if i + 1 < len(tl) else None)
        act = {'abort': f"aborted it{' in ' + q if q else ''}",
               'hop(reassign)': f"moved it from {q or 'its queue'} to {nxt or 'the next queue'}",
               'hop(restart)': f"restarted it in the next queue", 'log': 'logged it'}.get(x['act'], x['act'])
        steps.append(f"{'-' if not md else '•'} {x['at']}  {tick(x['rule_name'])} {act}")
    before, after = planned_rows(ev['plan']), planned_rows(fix_plan) if ok is not None else None
    verdict = {True: 'EXPLAIN on the fix: no nested loop', False: 'EXPLAIN on the fix: still a nested loop, or it failed',
               None: 'The fix was not checked'}[ok]
    if md:
        verdict = {True: ':white_check_mark: ', False: ':warning: ', None: ''}[ok] + verdict
    if before and after:
        verdict += f'. The planner\'s biggest step goes from {n(before)} rows to {n(after)} with the fix.'
    found = a.get('found') or []
    if isinstance(found, str):
        found = [found]
    spill = int(float(m.get('query_temp_blocks_to_disk') or 0))
    facts = (f"Stopped after {r.get('secs', m.get('query_execution_time'))} s and {m.get('query_cpu_time')} s of CPU, "
             f"with {n(m.get('nested_loop_join_row_count'))} rows already joined in a nested loop"
             + (f" and {spill:,} blocks spilled to disk" if spill else '')
             + (f". The planner put the full join at {n(before)} rows." if before else '.'))
    return '\n'.join([
        b('Who and when'),
        f"Run by {b(hit['username'])} on {r.get('day', '-')}: started {r.get('started', '-')}, {what} {r.get('ended', '-')} "
        f"({TZ_LABEL}), after {r.get('secs', '-')} s",
        '', b('What Redshift did'), *(steps or [f"- {hit['rules']}: {hit['last_action']}"]),
        '', b('The query'), code(ev['sql'][:1500]),
        '', b('The problem'), a.get('what_went_wrong') or '-', f"Redshift's own alert: {said}",
        '', b(f"What {MODEL.split('.')[-1]} found"), *[('• ' if md else '- ') + str(f) for f in found],
        '', b('Recommended query'), code((a.get('fix_sql') or '-')[:2000]), verdict,
        '', b('Why'), a.get('why') or '-',
        '', b('Table changes'), code(('\n'.join(changes) or 'none')[:1200]),
        '', b('Effect of stopping it'), facts, a.get('effect') or '',
        '', (f"_{MODEL.split('.')[-1]}, confidence {a.get('confidence')}. The fix was checked with EXPLAIN, never run._" if md
             else f"Model: {MODEL}, confidence {a.get('confidence')}. The fix was checked with EXPLAIN, never run.")])


def ask_model(hit, ev):
    cols = {}
    for c in ev['columns']:
        cols.setdefault(c['table_name'], []).append(f"{c['column_name']} {c['data_type']}")
    prompt = '\n\n'.join([
        f"Query {hit['query']} by {hit['username']} tripped: {hit['rules']}. Redshift's last action: {hit['last_action']}"
        f"{' (aborted)' if hit['aborted'] else ''}. It was stopped after {ev['run'].get('secs')} s in total.",
        'SQL:\n' + ev['sql'],
        "Redshift's own alerts:\n" + ('\n'.join(f"- {a['event']} -> {a['solution']}" for a in ev['alerts']) or 'none'),
        'Metrics:\n' + json.dumps(ev['metrics'], default=str),
        'Plan:\n' + '\n'.join(ev['plan']),
        'Tables:\n' + json.dumps(ev['tables'], default=str),
        'Columns:\n' + '\n'.join(f"{t}: {', '.join(c)}" for t, c in cols.items()),
        ASK])
    r = bedrock.converse(modelId=MODEL, system=[{'text': SYSTEM}],
                         messages=[{'role': 'user', 'content': [{'text': prompt}]}],
                         inferenceConfig={'maxTokens': 1500, 'temperature': 0})
    out = r['output']['message']['content'][-1]['text']
    m = re.search(r'\{.*\}', out, re.S)
    return json.loads(m.group(0))


def check_fix(fix):
    """EXPLAIN the suggested SQL (never run it). True if the new plan has no nested loop."""
    s = strip_tags(fix).rstrip(';').strip()
    if not re.match(r'(?is)^(select|with)\b', s) or ';' in s:
        return None, 'not checked (not a single SELECT)'
    try:
        plan = '\n'.join(r[next(iter(r))] for r in sql('explain ' + s))
    except Exception as e:
        return False, f'EXPLAIN failed: {e}'
    return ('Nested Loop' not in plan), plan


def slack_card(hit, ev, a, ok, fix_plan, said, changes):
    """A custom notification for Amazon Q Developer in chat applications (it renders this in Slack)."""
    return json.dumps({'version': '1.0', 'source': 'custom',
                       'content': {'textType': 'client-markdown',
                                   'title': f":rotating_light: Runaway query {hit['query']} stopped on {CLUSTER}",
                                   'description': report(hit, ev, a, ok, fix_plan, said, changes, True)[:7900]},
                       'metadata': {'additionalContext': {'cluster': CLUSTER, 'query': str(hit['query'])}}})


def handler(event=None, context=None):
    done = []
    for hit in new_hits():
        ev = evidence(hit['query'])
        try:
            a = ask_model(hit, ev)
        except Exception as e:
            a = {'what_went_wrong': f'No suggestion: {e}', 'fix_sql': '', 'table_changes': [], 'why': '', 'confidence': 'low'}
        a['fix_sql'] = strip_tags(a.get('fix_sql'))
        ok, plan = check_fix(a.get('fix_sql'))
        a['table_changes'] = [c for c in (a.get('table_changes') or []) if isinstance(c, str)]
        said = '; '.join(f"{x['event']} -> {x['solution']}" for x in ev['alerts']) or 'no alert logged'
        changes = a.get('table_changes') or []
        body = report(hit, ev, a, ok, plan, said, changes, False)
        sns.publish(TopicArn=TOPIC, Subject=f"Redshift query {hit['query']}: {hit['rules']}"[:100], Message=body)
        if SLACK_TOPIC:
            sns.publish(TopicArn=SLACK_TOPIC, Message=slack_card(hit, ev, a, ok, plan, said, changes))
        sql("""insert into pl_demo.advice(query_id, username, rules, action, sql_text, what_went_wrong, fix_sql,
                 table_changes, why, confidence, fix_plan_ok, redshift_said, model)
               values (:q::int, :u, :r, :a, :s, :w, :f, :t, :y, :c, case trim(:ok) when 'true' then true when 'false' then false end, :rs, :m)""",
            dict(q=hit['query'], u=hit['username'], r=hit['rules'], a='aborted' if hit['aborted'] else hit['last_action'],
                 s=ev['sql'][:65000], w=a.get('what_went_wrong'), f=(a.get('fix_sql') or '')[:65000],
                 t='\n'.join(changes)[:8000], y=a.get('why'), c=a.get('confidence'),
                 ok='null' if ok is None else str(ok).lower(), rs=said[:2000], m=MODEL))
        done.append(hit['query'])
    return {'handled': done}
