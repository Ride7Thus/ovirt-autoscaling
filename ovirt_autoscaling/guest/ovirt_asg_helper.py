#!/usr/bin/python3
"""
ovirt-asg-helper: the lifecycle helper of an instance of ovirt-autoscaling.

Like the scripts that poll the AWS instance metadata of an Auto Scaling instance: a systemd timer
runs it every 5 seconds. It reads the metadata of the instance (vendor_data2.json["autoscaling"]
of the metadata service of ovirt-ovn-metadata-agent, or the API of ovirt-autoscaling with the
instance token), keeps the values in /run/ovirt-autoscaling/

    target-lifecycle-state   InService, Standby, Terminated, Detached
    termination-time         while the instance is warned of its termination
    instance-action          {"action": "terminate", "time": ...} then
    rebalance                {"noticeTime": ...} while it is scheduled to be replaced
    group-name
    metadata.json            the whole tree (0600: it holds the instance token)

and runs the executables of /etc/ovirt-autoscaling/hooks.d/<event>/ in name order when

    termination-warning      the termination warning starts
    rebalance                the instance is scheduled to be replaced
    launching, terminating   a lifecycle hook of the transition waits for the instance

With complete = true, the lifecycle actions of hooks without a notification target are then
completed: CONTINUE, or ABANDON when a script failed. The scripts get ASG_* variables (see
script_env). Python 3.6 or later, the standard library only: it runs on the python of cloud-init.
"""
import configparser
import json
import os
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.request

CONF = '/etc/ovirt-autoscaling/helper.conf'
HOOKS = '/etc/ovirt-autoscaling/hooks.d'
RUN = '/run/ovirt-autoscaling'
STATE = '/var/lib/ovirt-asg-helper/state.json'
# vendor_data2.json[TARGET]: the name of the vendor data target of the hypervisors
TARGET = 'autoscaling'
TIMEOUT = 5
EVENTS = {
    'autoscaling:EC2_INSTANCE_LAUNCHING': 'launching',
    'autoscaling:EC2_INSTANCE_TERMINATING': 'terminating',
}
DEFAULTS = {
    'source': 'imds',
    'imds-url': 'http://169.254.169.254/openstack/latest/vendor_data2.json',
    'api-url': '',
    'vm-id': '',
    'instance-token': '',
    'ca-file': '',
    'complete': 'true',
}


def log(message):
    sys.stderr.write(message + '\n')
    sys.stderr.flush()


def load_config(path):
    parser = configparser.ConfigParser(interpolation=None)
    parser.read_dict({'helper': DEFAULTS})
    parser.read(path)
    section = parser['helper']
    cfg = dict(section)
    cfg['complete'] = section.getboolean('complete')
    return cfg


def http(method, url, headers=None, body=None, ca_file=None):
    """(status, body bytes); status 0 when the server could not be reached"""
    data = json.dumps(body).encode('utf-8') if body is not None else None
    request = urllib.request.Request(url, data=data, method=method, headers=dict(headers or {}))
    if data is not None:
        request.add_header('Content-Type', 'application/json')
    context = None
    if url.startswith('https:'):
        context = ssl.create_default_context(cafile=ca_file or None)
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT, context=context) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()
    except (urllib.error.URLError, OSError, ValueError) as e:
        log('%s %s: %s' % (method, url, getattr(e, 'reason', e)))
        return 0, b''


def _json(status, data):
    if status != 200:
        return None
    try:
        value = json.loads(data.decode('utf-8'))
    except ValueError:
        return None
    return value if isinstance(value, dict) else None


def fetch(cfg, get=None):
    """The metadata tree of the instance, or None"""
    get = get or http
    if cfg['source'] == 'imds':
        vendor = _json(*get('GET', cfg['imds-url']))
        tree = (vendor or {}).get(TARGET)
        if isinstance(tree, dict) and tree.get('autoscaling'):
            return tree
    if cfg['api-url'] and cfg['vm-id'] and cfg['instance-token']:
        url = '%s/v2/instances/%s/metadata' % (cfg['api-url'].rstrip('/'), cfg['vm-id'])
        return _json(*get('GET', url, {'X-Auth-Token': cfg['instance-token']}, None, cfg['ca-file']))
    return None


def _write(path, text, mode=0o644):
    tmp = path + '.tmp'
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    with os.fdopen(fd, 'w') as f:
        f.write(text)
    os.chmod(tmp, mode)
    os.rename(tmp, path)


def _remove(path):
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass


def values(tree):
    """The values of the run files: name -> text, None for an absent one"""
    autoscaling = tree.get('autoscaling') or {}
    spot = tree.get('spot') or {}
    rebalance = ((tree.get('events') or {}).get('recommendations') or {}).get('rebalance')
    action = spot.get('instance-action')
    return {
        'target-lifecycle-state': autoscaling.get('target-lifecycle-state'),
        'group-name': autoscaling.get('group-name'),
        'termination-time': spot.get('termination-time'),
        'instance-action': json.dumps(action) if action else None,
        'rebalance': json.dumps(rebalance) if rebalance else None,
    }


def write_run(run_dir, tree):
    os.makedirs(run_dir, exist_ok=True)
    _write(os.path.join(run_dir, 'metadata.json'), json.dumps(tree, indent=1), 0o600)
    for name, text in values(tree).items():
        path = os.path.join(run_dir, name)
        if text is None:
            _remove(path)
        else:
            _write(path, text + '\n')


def script_env(tree, run_dir, **extra):
    v = values(tree)
    lifecycle = tree.get('lifecycle') or {}
    env = dict(os.environ)
    env.update({
        'ASG_GROUP_NAME': v['group-name'] or '',
        'ASG_TARGET_LIFECYCLE_STATE': v['target-lifecycle-state'] or '',
        'ASG_TERMINATION_TIME': v['termination-time'] or '',
        'ASG_REBALANCE_NOTICE_TIME': json.loads(v['rebalance'])['noticeTime'] if v['rebalance'] else '',
        'ASG_VM_ID': lifecycle.get('vm-id') or '',
        'ASG_API_URL': lifecycle.get('api-url') or '',
        'ASG_METADATA': os.path.join(run_dir, 'metadata.json'),
    })
    env.update(extra)
    return env


def run_scripts(hooks_dir, event, env):
    """The executables of hooks.d/<event>/ in name order; True when all of them succeeded"""
    directory = os.path.join(hooks_dir, event)
    try:
        names = sorted(os.listdir(directory))
    except FileNotFoundError:
        return True
    ok = True
    for name in names:
        path = os.path.join(directory, name)
        if name.startswith('.') or not os.path.isfile(path) or not os.access(path, os.X_OK):
            continue
        log('%s: running %s' % (event, path))
        code = subprocess.call([path], env=env)
        if code != 0:
            log('%s: %s exited with %d' % (event, path, code))
            ok = False
    return ok


def complete(cfg, tree, action, result, post=None):
    """True when the action no longer waits (completed now, or already: 404 / 409)"""
    post = post or http
    lifecycle = tree.get('lifecycle') or {}
    url = lifecycle.get('complete-url')
    token = lifecycle.get('instance-token') or cfg['instance-token']
    if not url or not token:
        log('No complete-url or instance token: %s cannot be completed' % action['hook'])
        return True
    status, _ = post('POST', url, {'X-Auth-Token': token},
                     {'lifecycle_hook_name': action['hook'], 'result': result}, cfg['ca-file'])
    if status in (200, 404, 409):
        log('%s %s: %s (%s)' % (action['transition'], action['hook'], result, status))
        return True
    log('%s %s: completing failed (%s), trying again' % (action['transition'], action['hook'], status or 'no answer'))
    return False


def step(cfg, tree, state, hooks_dir=HOOKS, run_dir=RUN, runner=run_scripts, post=None):
    """One look at the tree: the scripts of what is new, the completions; returns the new state"""
    v = values(tree)
    new = {
        'termination-time': v['termination-time'],
        'rebalance': v['rebalance'],
        'actions': [],
        'to-complete': [],
    }
    if v['termination-time'] and v['termination-time'] != state.get('termination-time'):
        runner(hooks_dir, 'termination-warning', script_env(tree, run_dir))
    if v['rebalance'] and v['rebalance'] != state.get('rebalance'):
        runner(hooks_dir, 'rebalance', script_env(tree, run_dir))

    actions = [a for a in (tree.get('lifecycle') or {}).get('actions') or [] if a.get('lifecycle-transition') in EVENTS]
    seen = set(state.get('actions') or [])
    pending = [p for p in state.get('to-complete') or [] if any(a['id'] == p['id'] for a in actions)]
    for transition, event in EVENTS.items():
        fresh = [a for a in actions if a['lifecycle-transition'] == transition and a['id'] not in seen]
        if not fresh:
            continue
        hooks = ' '.join(a['lifecycle-hook-name'] for a in fresh)
        ok = runner(hooks_dir, event, script_env(tree, run_dir, ASG_LIFECYCLE_TRANSITION=transition,
                                                 ASG_LIFECYCLE_HOOK_NAMES=hooks))
        for a in fresh:
            if a.get('for-instance') and cfg['complete']:
                pending.append({'id': a['id'], 'hook': a['lifecycle-hook-name'], 'transition': transition,
                                'result': 'CONTINUE' if ok else 'ABANDON'})
    for p in pending:
        if not complete(cfg, tree, p, p['result'], post):
            new['to-complete'].append(p)
    new['actions'] = sorted(a['id'] for a in actions)
    return new


def load_state(path):
    try:
        with open(path) as f:
            state = json.load(f)
        return state if isinstance(state, dict) else {}
    except (OSError, ValueError):
        return {}


def save_state(path, state):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    _write(path, json.dumps(state), 0o600)


def main(argv=None):
    import argparse

    parser = argparse.ArgumentParser(description='The lifecycle helper of an ovirt-autoscaling instance')
    parser.add_argument('--config', default=CONF)
    parser.add_argument('--hooks-dir', default=HOOKS)
    parser.add_argument('--run-dir', default=RUN)
    parser.add_argument('--state-file', default=STATE)
    parser.add_argument('--loop', type=float, metavar='SECONDS', help='look every SECONDS instead of once')
    args = parser.parse_args(argv)
    cfg = load_config(args.config)
    while True:
        tree = fetch(cfg)
        if tree is None:
            log('No metadata of the instance')
        else:
            write_run(args.run_dir, tree)
            state = step(cfg, tree, load_state(args.state_file), args.hooks_dir, args.run_dir)
            save_state(args.state_file, state)
        if not args.loop:
            return 0 if tree is not None else 1
        time.sleep(args.loop)


if __name__ == '__main__':
    sys.exit(main())
