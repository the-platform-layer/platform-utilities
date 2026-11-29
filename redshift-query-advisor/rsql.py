# Run SQL on pl-demo-advisor through the Data API with temporary credentials (no password).
# Usage: python3 rsql.py <db_user> "<sql>"   or   python3 rsql.py <db_user> -f file.sql   (one statement per ';')
import json, sys, time
from aws import run

CLUSTER = 'pl-demo-advisor'


def q(db_user, text, wait=True, show=True):
    _, out = run(['redshift-data', 'execute-statement', '--cluster-identifier', CLUSTER, '--database', 'dev',
                  '--db-user', db_user, '--sql', text, '--output', 'json'], quiet=True)
    sid = json.loads(out)['Id']
    if not wait:
        return sid
    while True:
        _, out = run(['redshift-data', 'describe-statement', '--id', sid, '--output', 'json'], quiet=True)
        d = json.loads(out)
        if d['Status'] in ('FINISHED', 'FAILED', 'ABORTED'):
            break
        time.sleep(1)
    if d['Status'] != 'FINISHED':
        print(f"{d['Status']}: {d.get('Error')}\n  :: {text[:160]}")
        return None
    if not d.get('HasResultSet'):
        if show:
            print(f"ok ({d.get('ResultRows', 0)} rows, {d.get('Duration', 0) / 1e9:.1f}s) :: {text[:90]}")
        return []
    _, out = run(['redshift-data', 'get-statement-result', '--id', sid, '--output', 'json'], quiet=True)
    r = json.loads(out)
    cols = [c['name'] for c in r['ColumnMetadata']]
    rows = [[None if f.get('isNull') else next(iter(f.values())) for f in rec] for rec in r['Records']]
    if show:
        print(' | '.join(cols))
        for row in rows:
            print(' | '.join(str(v) for v in row))
    return rows


def statements(path):
    body = '\n'.join(l for l in open(path) if not l.strip().startswith('--'))
    return [s.strip() for s in body.split(';') if s.strip()]


if __name__ == '__main__':
    user = sys.argv[1]
    if sys.argv[2] == '-f':
        for s in statements(sys.argv[3]):
            q(user, s)
    else:
        q(user, sys.argv[2])
