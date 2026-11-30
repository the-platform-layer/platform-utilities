"""Delete everything setup.py created, in a safe order. Safe to run twice: 'not found' is ignored.

Usage: python3 cleanup.py            (asks before deleting)
       python3 cleanup.py --yes
       python3 cleanup.py --pause    (only pause the cluster; storage is still billed)
"""
import sys
from aws import run, account, REGION

CLUSTER, PG, FN, RULE = 'pl-demo-advisor', 'pl-demo-qmr', 'pl-demo-query-advisor', 'pl-demo-advisor-every-minute'


def step(label, args):
    code, _ = run(args, check=False, quiet=True)
    print(f"{'ok  ' if code == 0 else 'skip'} {label}")


def main():
    if '--pause' in sys.argv:
        step('pause cluster', ['redshift', 'pause-cluster', '--cluster-identifier', CLUSTER])
        step('disable schedule', ['events', 'disable-rule', '--name', RULE])
        return
    if '--yes' not in sys.argv and input('Delete every pl-demo advisor resource? [y/N] ').lower() != 'y':
        return
    acct = account()
    step('schedule targets', ['events', 'remove-targets', '--rule', RULE, '--ids', 'pl-demo-advisor'])
    step('schedule', ['events', 'delete-rule', '--name', RULE])
    step('Lambda', ['lambda', 'delete-function', '--function-name', FN])
    step('Lambda logs', ['logs', 'delete-log-group', '--log-group-name', f'/aws/lambda/{FN}'])
    step('Slack channel link', ['chatbot', 'delete-slack-channel-configuration', '--chat-configuration-arn',
         f'arn:aws:chatbot::{acct}:chat-configuration/slack-channel/pl-demo-query-advice-slack', '--region', 'us-east-2'])
    step('Slack topic', ['sns', 'delete-topic', '--topic-arn', f'arn:aws:sns:{REGION}:{acct}:pl-demo-query-advice-slack'])
    step('Slack notification role', ['iam', 'delete-role', '--role-name', 'pl-demo-chatbot-role'])
    step('SNS topic', ['sns', 'delete-topic', '--topic-arn', f'arn:aws:sns:{REGION}:{acct}:pl-demo-query-advice'])
    step('Lambda role policy', ['iam', 'delete-role-policy', '--role-name', 'pl-demo-advisor-role', '--policy-name', 'pl-demo-advisor'])
    step('Lambda role', ['iam', 'delete-role', '--role-name', 'pl-demo-advisor-role'])
    step('cluster (no final snapshot; its managed secret goes with it)',
         ['redshift', 'delete-cluster', '--cluster-identifier', CLUSTER, '--skip-final-cluster-snapshot'])
    step('wait for the cluster to go', ['redshift', 'wait', 'cluster-deleted', '--cluster-identifier', CLUSTER])
    step('parameter group', ['redshift', 'delete-cluster-parameter-group', '--parameter-group-name', PG])
    step('cluster role policy', ['iam', 'delete-role-policy', '--role-name', 'pl-demo-advisor-cluster-role', '--policy-name', 'pl-demo-tickit-read'])
    step('cluster role', ['iam', 'delete-role', '--role-name', 'pl-demo-advisor-cluster-role'])
    left = run(['redshift', 'describe-clusters', '--query', "Clusters[?starts_with(ClusterIdentifier,'pl-demo')].ClusterIdentifier",
                '--output', 'text'], check=False, quiet=True)[1].strip()
    print('clusters left:', left or 'none')


if __name__ == '__main__':
    main()
