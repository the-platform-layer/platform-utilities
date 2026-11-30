# AWS CLI calls for this utility with a demo key. The key never prints.
# The key comes from an env file: $ADVISOR_ENV_FILE, else ./.env, else ../.env, else the content-factory .env.
# It must define <VAR>_ACCESS_KEY_ID and <VAR>_SECRET_ACCESS_KEY, where VAR is $ADVISOR_AWS_KEY_VAR (default AWS_DEMO_5930).
# Usage: python3 aws.py <aws args...>
# Reads (list/describe/get/...) run as they are. Anything else must name a pl-demo- / pl_demo resource.
import os, re, sys, shutil, subprocess

HERE = os.path.dirname(os.path.abspath(__file__))
REGION = os.environ.get('ADVISOR_REGION', 'us-east-1')
READ = re.compile(r'^(list|describe|get|converse|wait|lookup|batch-get|simulate|filter)')
DENY = {('secretsmanager', 'get-secret-value'), ('iam', 'create-access-key'), ('iam', 'create-login-profile'),
        ('iam', 'update-login-profile')}
SLR_OK = {'redshift.amazonaws.com', 'management.chatbot.amazonaws.com'}


def _env():
    paths = [os.environ.get('ADVISOR_ENV_FILE'), os.path.join(HERE, '.env'), os.path.join(HERE, '..', '.env'),
             os.path.expanduser('~/Documents/Workspace/content-factory/.env')]
    for p in filter(None, paths):
        if os.path.exists(p):
            out = {}
            for line in open(p):
                line = line.strip()
                if line and not line.startswith('#') and '=' in line:
                    k, v = line.split('=', 1)
                    out[k.strip()] = v.strip().strip('"').strip("'")
            return out
    raise SystemExit('no env file with the demo key found')


def run(args, check=True, quiet=False):
    e = _env()
    var = os.environ.get('ADVISOR_AWS_KEY_VAR', 'AWS_DEMO_5930')
    kid, sec = e[f'{var}_ACCESS_KEY_ID'], e[f'{var}_SECRET_ACCESS_KEY']
    svc, verb = args[0], args[1]
    if (svc, verb) in DENY or (svc == 'sts' and verb != 'get-caller-identity'):
        raise SystemExit(f'blocked: {svc} {verb}')
    # AWS's own service-linked roles for the services this utility uses are the one exception to the naming rule
    slr = svc == 'iam' and verb == 'create-service-linked-role' and any(a in SLR_OK for a in args)
    if not READ.match(verb) and not slr and not any(re.search(r'pl[-_]demo', a) for a in args):
        raise SystemExit(f'blocked: {svc} {verb} must name a pl-demo- resource')
    cenv = {k: v for k, v in os.environ.items() if not k.startswith('AWS_')}
    cenv.update(AWS_ACCESS_KEY_ID=kid, AWS_SECRET_ACCESS_KEY=sec, AWS_DEFAULT_REGION=REGION, AWS_PAGER='')
    r = subprocess.run([shutil.which('aws') or '/usr/local/bin/aws'] + list(args), env=cenv, cwd=HERE,
                       capture_output=True, text=True, timeout=600)
    out = (r.stdout + r.stderr).replace(kid, '***').replace(sec, '***')
    if not quiet:
        print(out[-8000:])
    if check and r.returncode:
        raise RuntimeError(out[-2000:])
    return r.returncode, r.stdout.replace(kid, '***')


def account():
    return run(['sts', 'get-caller-identity', '--query', 'Account', '--output', 'text'], quiet=True)[1].strip()


if __name__ == '__main__':
    code, _ = run(sys.argv[1:], check=False)
    sys.exit(code)
