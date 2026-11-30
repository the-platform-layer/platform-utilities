"""Create everything for the Redshift query advisor. Safe to run again: each step skips what already exists.

Usage: python3 setup.py --email you@example.com [--model us.anthropic.claude-sonnet-4-6]
       [--slack-team-id T... --slack-channel-id C...]   (Slack: authorise the workspace once in the console first)
"""
import argparse, json, os, subprocess, time
from aws import run, account, REGION
from rsql import q, statements

HERE = os.path.dirname(os.path.abspath(__file__))
CLUSTER, PG, FN, RULE, TOPIC = 'pl-demo-advisor', 'pl-demo-qmr', 'pl-demo-query-advisor', 'pl-demo-advisor-every-minute', 'pl-demo-query-advice'
SLACK_TOPIC, CHAT_ROLE, CHAT_REGION = 'pl-demo-query-advice-slack', 'pl-demo-chatbot-role', 'us-east-2'
CLUSTER_ROLE, FN_ROLE = 'pl-demo-advisor-cluster-role', 'pl-demo-advisor-role'


def exists(args):
    return run(args, check=False, quiet=True)[0] == 0


def p(path):
    return os.path.join(HERE, path)


def params_file():
    wlm = json.load(open(p('wlm.json')))
    json.dump([{'ParameterName': 'wlm_json_configuration', 'ParameterValue': json.dumps(wlm), 'ApplyType': 'static'},
               {'ParameterName': 'require_ssl', 'ParameterValue': 'true', 'ApplyType': 'static'}], open(p('params.json'), 'w'))
    return 'file://params.json'


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--email', required=True)
    ap.add_argument('--model', default='us.anthropic.claude-sonnet-4-6')
    ap.add_argument('--node-type', default='rg.large')
    ap.add_argument('--slack-team-id')
    ap.add_argument('--slack-channel-id')
    ap.add_argument('--timezone', default='UTC', help='times on the card, e.g. Australia/Melbourne')
    a = ap.parse_args()
    acct = account()
    role_arn = f'arn:aws:iam::{acct}:role/{CLUSTER_ROLE}'

    print('1. cluster role')
    if not exists(['iam', 'get-role', '--role-name', CLUSTER_ROLE]):
        run(['iam', 'create-role', '--role-name', CLUSTER_ROLE, '--assume-role-policy-document', 'file://iam/cluster-trust.json'], quiet=True)
    run(['iam', 'put-role-policy', '--role-name', CLUSTER_ROLE, '--policy-name', 'pl-demo-tickit-read',
         '--policy-document', 'file://iam/cluster-s3.json'], quiet=True)

    print('2. parameter group with the WLM rules')
    if not exists(['redshift', 'describe-cluster-parameter-groups', '--parameter-group-name', PG]):
        run(['redshift', 'create-cluster-parameter-group', '--parameter-group-name', PG, '--parameter-group-family',
             'redshift-2.0', '--description', 'pl-demo QMR rules for the query advisor'], quiet=True)
    want = json.dumps(json.load(open(p('wlm.json'))))
    have = run(['redshift', 'describe-cluster-parameters', '--parameter-group-name', PG, '--query',
                "Parameters[?ParameterName=='wlm_json_configuration'].ParameterValue", '--output', 'text'], quiet=True)[1].strip()
    try:
        same = json.loads(have) == json.loads(want)
    except ValueError:
        same = False
    if not same:  # only when the rules changed: a change needs a cluster reboot
        run(['redshift', 'modify-cluster-parameter-group', '--parameter-group-name', PG, '--parameters', params_file()], quiet=True)

    print('3. cluster (about 10 minutes the first time)')
    if not exists(['redshift', 'describe-clusters', '--cluster-identifier', CLUSTER]):
        for i in range(3):  # the Redshift service-linked role can take a moment to appear in a new account
            code, _ = run(['redshift', 'create-cluster', '--cluster-identifier', CLUSTER, '--cluster-type', 'single-node',
                           '--node-type', a.node_type, '--db-name', 'dev', '--master-username', 'awsuser',
                           '--manage-master-password', '--cluster-parameter-group-name', PG, '--iam-roles', role_arn,
                           '--default-iam-role-arn', role_arn, '--no-publicly-accessible', '--encrypted',
                           '--tags', 'Key=project,Value=pl-demo'], check=False)
            if code == 0:
                break
            time.sleep(20)
    run(['redshift', 'wait', 'cluster-available', '--cluster-identifier', CLUSTER], quiet=True)

    print('4. sample data, users, advice table')
    have = q('awsuser', "select count(*) from pg_tables where schemaname='pl_demo' and tablename='advice'", show=False)
    if not have or not int(have[0][0]):
        for s in statements(p('sql/setup.sql')):
            q('awsuser', s)

    print('5. SNS topic and email')
    topic = run(['sns', 'create-topic', '--name', TOPIC, '--tags', 'Key=project,Value=pl-demo', '--query', 'TopicArn',
                 '--output', 'text'], quiet=True)[1].strip()
    subs = run(['sns', 'list-subscriptions-by-topic', '--topic-arn', topic, '--query', 'Subscriptions[].Endpoint',
                '--output', 'text'], quiet=True)[1]
    if a.email not in subs:
        run(['sns', 'subscribe', '--topic-arn', topic, '--protocol', 'email', '--notification-endpoint', a.email], quiet=True)
        print('   check the inbox and click the AWS confirmation link once')

    slack_topic = ''
    if a.slack_team_id and a.slack_channel_id:
        print('5b. Slack: topic, notification role, channel (Amazon Q Developer in chat applications)')
        slack_topic = run(['sns', 'create-topic', '--name', SLACK_TOPIC, '--tags', 'Key=project,Value=pl-demo', '--query',
                           'TopicArn', '--output', 'text'], quiet=True)[1].strip()
        if not exists(['iam', 'get-role', '--role-name', CHAT_ROLE]):
            run(['iam', 'create-role', '--role-name', CHAT_ROLE, '--assume-role-policy-document', 'file://iam/chatbot-trust.json'], quiet=True)
            time.sleep(10)
        cfg = ['--configuration-name', SLACK_TOPIC, '--slack-channel-id', a.slack_channel_id,
               '--iam-role-arn', f'arn:aws:iam::{acct}:role/{CHAT_ROLE}', '--sns-topic-arns', slack_topic,
               # notifications only: chat commands are denied, whatever the channel types
               '--guardrail-policy-arns', 'arn:aws:iam::aws:policy/AWSDenyAll', '--logging-level', 'NONE', '--region', CHAT_REGION]
        arn = f'arn:aws:chatbot::{acct}:chat-configuration/slack-channel/{SLACK_TOPIC}'
        # Amazon Q Developer needs its service-linked role to subscribe the channel to SNS (the console makes it; the CLI doesn't)
        run(['iam', 'create-service-linked-role', '--aws-service-name', 'management.chatbot.amazonaws.com'], check=False, quiet=True)
        have = run(['chatbot', 'describe-slack-channel-configurations', '--chat-configuration-arn', arn, '--region', CHAT_REGION,
                    '--query', 'length(SlackChannelConfigurations)', '--output', 'text'], check=False, quiet=True)[1].strip()
        if have not in ('', '0', 'None'):
            run(['chatbot', 'update-slack-channel-configuration', '--chat-configuration-arn', arn] + [x for x in cfg if x != '--configuration-name' and x != SLACK_TOPIC], quiet=True)
        else:
            for i in range(6):
                code, _ = run(['chatbot', 'create-slack-channel-configuration', '--slack-team-id', a.slack_team_id] + cfg,
                              check=False, quiet=True)
                if code == 0:
                    break
                time.sleep(10)
            else:
                raise RuntimeError('could not link the Slack channel; see the last error above')
        print('   in Slack, invite the app to the channel once: /invite @Amazon Q')

    print('6. Lambda role')
    base = a.model.split('.', 1)[1] if a.model.split('.')[0] in ('us', 'eu', 'apac', 'global', 'au') else a.model
    pol = open(p('iam/lambda-policy.template.json')).read()
    for k, v in dict(REGION=REGION, ACCOUNT=acct, MODEL_ID=a.model, MODEL_BASE=base).items():
        pol = pol.replace('{' + k + '}', v)
    open(p('iam/lambda-policy.json'), 'w').write(pol)
    if not exists(['iam', 'get-role', '--role-name', FN_ROLE]):
        run(['iam', 'create-role', '--role-name', FN_ROLE, '--assume-role-policy-document', 'file://iam/lambda-trust.json'], quiet=True)
        time.sleep(10)
    run(['iam', 'put-role-policy', '--role-name', FN_ROLE, '--policy-name', 'pl-demo-advisor',
         '--policy-document', 'file://iam/lambda-policy.json'], quiet=True)

    print('7. Lambda')
    subprocess.run(['zip', '-q', '-j', p('build.zip'), p('lambda/advisor.py')], check=True)
    envs = f'Variables={{CLUSTER_ID={CLUSTER},TOPIC_ARN={topic},MODEL_ID={a.model},SLACK_TOPIC_ARN={slack_topic},DISPLAY_TZ={a.timezone}}}'
    if exists(['lambda', 'get-function', '--function-name', FN]):
        run(['lambda', 'update-function-code', '--function-name', FN, '--zip-file', 'fileb://build.zip'], quiet=True)
        run(['lambda', 'wait', 'function-updated-v2', '--function-name', FN], quiet=True)
        run(['lambda', 'update-function-configuration', '--function-name', FN, '--environment', envs], quiet=True)
    else:
        for i in range(6):  # a new IAM role takes a few seconds before Lambda can use it
            code, _ = run(['lambda', 'create-function', '--function-name', FN, '--runtime', 'python3.13', '--handler',
                           'advisor.handler', '--timeout', '300', '--memory-size', '256', '--role',
                           f'arn:aws:iam::{acct}:role/{FN_ROLE}', '--zip-file', 'fileb://build.zip', '--environment', envs,
                           '--tags', 'project=pl-demo'], check=False, quiet=True)
            if code == 0:
                break
            time.sleep(10)
    run(['lambda', 'wait', 'function-active-v2', '--function-name', FN], quiet=True)

    print('8. every-minute schedule')
    rule_arn = run(['events', 'put-rule', '--name', RULE, '--schedule-expression', 'rate(1 minute)', '--state', 'ENABLED',
                    '--tags', 'Key=project,Value=pl-demo', '--query', 'RuleArn', '--output', 'text'], quiet=True)[1].strip()
    run(['lambda', 'add-permission', '--function-name', FN, '--statement-id', 'pl-demo-events', '--action',
         'lambda:InvokeFunction', '--principal', 'events.amazonaws.com', '--source-arn', rule_arn], check=False, quiet=True)
    run(['events', 'put-targets', '--rule', RULE, '--targets',
         f'Id=pl-demo-advisor,Arn=arn:aws:lambda:{REGION}:{acct}:function:{FN}'], quiet=True)

    st = run(['redshift', 'describe-clusters', '--cluster-identifier', CLUSTER, '--query',
              'Clusters[0].ClusterParameterGroups[0].ParameterApplyStatus', '--output', 'text'], quiet=True)[1].strip()
    if st == 'pending-reboot':
        print('WLM changes are waiting for a reboot: python3 aws.py redshift reboot-cluster --cluster-identifier pl-demo-advisor')
    print('done')


if __name__ == '__main__':
    main()
