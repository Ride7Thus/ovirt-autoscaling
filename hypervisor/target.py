#!/usr/bin/python3
"""
ovirt-ovn-metadata-agent-autoscaling: the metadata of ovirt-autoscaling instances for
ovirt-ovn-metadata-agent on a hypervisor.

The agent POSTs {"vm-id", "instance-id", "hostname", ...} of a VM to the unix sockets of this
service (socket activation, ovirt-ovn-metadata-agent-autoscaling.socket):

    vendordata.sock  a vendor data target (vendor-targets.d/autoscaling.conf): the answer is the
                     tree of GET /v2/instances/{vm-id}/metadata of ovirt-autoscaling and becomes
                     vendor_data2.json["autoscaling"]; its "cloud-init" installs the lifecycle helper
    ec2.sock         an EC2 meta-data provider (ec2-meta.d/autoscaling.conf): the same tree as the
                     branches meta-data/autoscaling/, spot/, events/recommendations/ and the tags

404 when the VM is in no group (cached negative-cache-ttl seconds), 503 when ovirt-autoscaling
cannot answer and no answer of the last stale-ttl seconds is left. The service logs in to the
engine SSO with the account of the agent ([ENGINE] user, password-file) unless target.conf names
another; the account needs [AUTH] metadata-reader-role-id of ovirt-autoscaling (ReadOnlyAdmin).
Tokens and answers are never logged. Python 3.6 or later, the standard library only.
"""
import argparse
import configparser
import glob
import http.server
import json
import logging
import os
import signal
import socket
import socketserver
import ssl
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

LOG = logging.getLogger('ovirt-ovn-metadata-agent-autoscaling')

CONF = '/etc/ovirt-ovn-metadata-agent-autoscaling/target.conf'
AGENT_CONF = '/etc/ovirt-ovn-metadata-agent/ovirt-ovn-metadata-agent.conf'
MAX_BODY = 4096
DRAIN_BODY = 65536
EC2_KINDS = ('ec2',)

DEFAULTS = {
    'TARGET': {
        # the API of ovirt-autoscaling; empty: https://<host of [ENGINE] url>/ovirt-autoscaling-api
        'url': '',
        'ca-file': '',
        'timeout': '3',
        'cache-ttl': '5',
        'negative-cache-ttl': '60',
        'stale-ttl': '600',
    },
    'ENGINE': {
        'url': '',
        'user': 'ovirt-ovn-metadata@internal',
        'password-file': '/etc/ovirt-ovn-metadata-agent/engine.secret',
        'ca-file': '/etc/pki/vdsm/certs/cacert.pem',
    },
}


class Settings(object):
    def __init__(self, target, engine):
        self.engine_url = engine['url'].rstrip('/')
        self.user = engine['user']
        self.password_file = engine['password-file']
        self.engine_ca = engine['ca-file'] or None
        url = target['url'].rstrip('/')
        if not url and self.engine_url:
            parts = urllib.parse.urlsplit(self.engine_url)
            url = '%s://%s/ovirt-autoscaling-api' % (parts.scheme, parts.netloc)
        self.url = url
        self.ca_file = target['ca-file'] or self.engine_ca
        self.timeout = float(target['timeout'])
        self.cache_ttl = float(target['cache-ttl'])
        self.negative_ttl = float(target['negative-cache-ttl'])
        self.stale_ttl = float(target['stale-ttl'])


def agent_files(main):
    """The agent's main file and its conf.d/*.conf, like the agent reads them"""
    conf_d = os.path.join(os.path.dirname(main), 'conf.d')
    return [main] + sorted(glob.glob(os.path.join(conf_d, '*.conf')))


def load_settings(path=CONF, agent=AGENT_CONF):
    """[ENGINE] of the agent, then target.conf ([TARGET], and [ENGINE] to use another account)"""
    parser = configparser.ConfigParser(interpolation=None)
    parser.read_dict(DEFAULTS)
    agent_parser = configparser.ConfigParser(interpolation=None)
    agent_parser.read(agent_files(agent))
    if agent_parser.has_section('ENGINE'):
        for key in DEFAULTS['ENGINE']:
            if agent_parser.has_option('ENGINE', key):
                parser.set('ENGINE', key, agent_parser.get('ENGINE', key))
    parser.read(path)
    settings = Settings(parser['TARGET'], parser['ENGINE'])
    if not settings.url:
        raise ValueError('No ovirt-autoscaling API: set [TARGET] url, or [ENGINE] url of the agent')
    return settings


class BackendError(Exception):
    pass


def _context(ca_file):
    return ssl.create_default_context(cafile=ca_file or None)


def request(method, url, headers, data, timeout, ca_file):
    """(status, body); raises BackendError when the server cannot be reached"""
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    context = _context(ca_file) if url.startswith('https:') else None
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=context) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()
    except (urllib.error.URLError, OSError, ValueError) as e:
        raise BackendError(str(getattr(e, 'reason', e)) or type(e).__name__)


class Sso(object):
    """A token of the engine SSO for the account (password grant), kept until shortly before it ends"""

    def __init__(self, settings, send=request, clock=time.time):
        self.settings = settings
        self._send = send
        self._clock = clock
        self._token = None
        self._until = 0
        self._lock = threading.Lock()

    def _password(self):
        with open(self.settings.password_file) as f:
            return f.readline().rstrip('\n')

    def token(self):
        with self._lock:
            if self._token and self._clock() < self._until:
                return self._token
            s = self.settings
            if not s.engine_url:
                raise BackendError('[ENGINE] url is not set')
            data = urllib.parse.urlencode({'grant_type': 'password', 'scope': 'ovirt-app-api',
                                           'username': s.user, 'password': self._password()}).encode('ascii')
            status, body = self._send('POST', s.engine_url + '/sso/oauth/token',
                                      {'Accept': 'application/json',
                                       'Content-Type': 'application/x-www-form-urlencoded'},
                                      data, s.timeout, s.engine_ca)
            try:
                answer = json.loads(body.decode('utf-8'))
            except ValueError:
                answer = {}
            if status != 200 or not answer.get('access_token'):
                raise BackendError('the engine SSO refused the account %s (%s %s)' % (
                    s.user, status, answer.get('error', '')))
            self._token = answer['access_token']
            try:
                self._until = int(answer['exp']) / 1000.0 - 60
            except (KeyError, TypeError, ValueError):
                self._until = self._clock() + 1800
            return self._token

    def forget(self):
        with self._lock:
            self._token = None


class Backend(object):
    def __init__(self, settings, sso, send=request):
        self.settings = settings
        self.sso = sso
        self._send = send

    def metadata(self, vm_id):
        """(status, tree or None)"""
        url = '%s/v2/instances/%s/metadata' % (self.settings.url, vm_id)
        for attempt in (1, 2):
            headers = {'Accept': 'application/json', 'Authorization': 'Bearer ' + self.sso.token()}
            status, body = self._send('GET', url, headers, None, self.settings.timeout, self.settings.ca_file)
            if status == 401 and attempt == 1:
                self.sso.forget()  # the session ended: log in again
                continue
            break
        if status != 200:
            return status, None
        try:
            tree = json.loads(body.decode('utf-8'))
        except ValueError:
            raise BackendError('the answer is not JSON')
        if not isinstance(tree, dict):
            raise BackendError('the answer is not a JSON object')
        return 200, tree


class Cache(object):
    """Answers per VM: cache-ttl, 404 negative-cache-ttl, the last answer stale-ttl while failing"""

    def __init__(self, settings, fetch, clock=time.monotonic):
        self.settings = settings
        self._fetch = fetch
        self._clock = clock
        self._entries = {}   # vm -> [expires, status, tree, fetched]
        self._lock = threading.Lock()
        self._vm_locks = {}

    def get(self, vm_id):
        """(status, tree): 200, 404 or 503"""
        with self._lock:
            vm_lock = self._vm_locks.setdefault(vm_id, threading.Lock())
        with vm_lock:
            now = self._clock()
            entry = self._entries.get(vm_id)
            if entry and now < entry[0]:
                return entry[1], entry[2]
            try:
                status, tree = self._fetch(vm_id)
            except BackendError as e:
                status, tree, reason = None, None, str(e)
            else:
                reason = 'HTTP %s' % status
            s = self.settings
            if status == 200:
                self._entries[vm_id] = [now + s.cache_ttl, 200, tree, now]
                return 200, tree
            if status == 404:
                self._entries[vm_id] = [now + s.negative_ttl, 404, None, now]
                return 404, None
            last = entry if entry and entry[1] == 200 and now - entry[3] <= s.stale_ttl else None
            if last is not None:
                LOG.warning('VM %s: ovirt-autoscaling failed (%s): the answer of %d s ago is served',
                            vm_id, reason, int(now - last[3]))
                self._entries[vm_id] = [now + s.cache_ttl, 200, last[2], last[3]]
                return 200, last[2]
            LOG.warning('VM %s: ovirt-autoscaling failed (%s)', vm_id, reason)
            self._entries[vm_id] = [now + s.cache_ttl, 503, None, now]
            return 503, None

    def prune(self):
        now = self._clock()
        keep = self.settings.stale_ttl
        with self._lock:
            for vm_id in [v for v, e in self._entries.items() if now - e[3] > keep and now >= e[0]]:
                del self._entries[vm_id]
                self._vm_locks.pop(vm_id, None)


def _leaf(value):
    return json.dumps(value, separators=(',', ':'))


def ec2_branches(tree):
    """The tree as branches of an EC2 meta-data provider: objects are directories, strings leaves"""
    branches = {}
    state = (tree.get('autoscaling') or {}).get('target-lifecycle-state')
    if state:
        branches['autoscaling'] = {'target-lifecycle-state': state}
    spot = tree.get('spot')
    if spot:
        branches['spot'] = {'instance-action': _leaf(spot['instance-action']),
                            'termination-time': spot['termination-time']}
    rebalance = ((tree.get('events') or {}).get('recommendations') or {}).get('rebalance')
    if rebalance:
        branches['events'] = {'recommendations': {'rebalance': _leaf(rebalance)}}
    tags = tree.get('tags')
    if tags:
        branches['tags'] = dict((str(k), str(v)) for k, v in tags.items())
    return branches


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    server_version = 'ovirt-ovn-metadata-agent-autoscaling'

    def address_string(self):
        return self.server.kind

    def log_message(self, fmt, *args):
        LOG.debug('%s: ' + fmt, self.server.kind, *args)

    def _answer(self, status, value=None):
        body = json.dumps(value if value is not None else {'error': self.responses[status][0]}).encode('utf-8')
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Connection', 'close')
        self.end_headers()
        self.wfile.write(body)
        self.close_connection = True

    def _length(self):
        try:
            return int(self.headers.get('Content-Length') or 0)
        except ValueError:
            return None

    def _refuse(self, status, length):
        """Read a body that is not used, so that the client gets the answer and not a broken pipe"""
        if length is not None and 0 < length <= DRAIN_BODY:
            self.rfile.read(length)
        self._answer(status)

    def do_POST(self):
        length = self._length()
        if self.path != '/':
            return self._refuse(404, length)
        if length is None or length < 0:
            return self._answer(400)
        if length > MAX_BODY:
            return self._refuse(413, length)
        try:
            body = json.loads(self.rfile.read(length).decode('utf-8'))
            vm_id = str(uuid.UUID(str(body['vm-id'])))
        except (ValueError, KeyError, TypeError, AttributeError):
            return self._answer(400)
        status, tree = self.server.cache.get(vm_id)
        if status != 200:
            return self._answer(status)
        self._answer(200, ec2_branches(tree) if self.server.kind in EC2_KINDS else tree)

    def _not_allowed(self):
        self._refuse(405, self._length())

    do_GET = do_PUT = do_DELETE = do_PATCH = do_HEAD = _not_allowed


class Server(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True

    def __init__(self, kind, cache, sock=None, path=None):
        self.kind = kind
        self.cache = cache
        if sock is not None:
            socketserver.UnixStreamServer.__init__(self, '', Handler, bind_and_activate=False)
            self.socket.close()
            self.socket = sock
        else:
            if os.path.exists(path):
                os.unlink(path)
            socketserver.UnixStreamServer.__init__(self, path, Handler)


def kind_of(path):
    """vendordata or ec2, by the name of the socket file"""
    name = os.path.basename(path or '')
    return 'ec2' if name.startswith('ec2') else 'vendordata'


def activated_sockets():
    """The sockets systemd passes (LISTEN_FDS), as (kind, socket)"""
    if os.environ.get('LISTEN_PID') != str(os.getpid()):
        return []
    result = []
    for fd in range(3, 3 + int(os.environ.get('LISTEN_FDS', '0'))):
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM, 0, fd)
        result.append((kind_of(sock.getsockname()), sock))
    return result


def serve(servers, stop):
    threads = []
    for server in servers:
        thread = threading.Thread(target=server.serve_forever, name=server.kind)
        thread.daemon = True
        thread.start()
        threads.append(thread)
    while not stop.wait(60):
        for server in servers:
            server.cache.prune()
    for server in servers:
        server.shutdown()
        server.server_close()


def main(argv=None):
    parser = argparse.ArgumentParser(description='Metadata of ovirt-autoscaling instances for ovirt-ovn-metadata-agent')
    parser.add_argument('--config', default=CONF)
    parser.add_argument('--agent-config', default=AGENT_CONF)
    parser.add_argument('--listen', action='append', default=[], metavar='PATH',
                        help='a unix socket to listen at instead of the ones of systemd (ec2*: the EC2 provider)')
    parser.add_argument('--debug', action='store_true')
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.debug else logging.INFO, format='%(levelname)s %(message)s')
    try:
        settings = load_settings(args.config, args.agent_config)
    except (ValueError, configparser.Error) as e:
        LOG.error('%s', e)
        return 1
    backend = Backend(settings, Sso(settings))
    cache = Cache(settings, backend.metadata)
    if args.listen:
        servers = [Server(kind_of(path), cache, path=path) for path in args.listen]
    else:
        servers = [Server(kind, cache, sock=sock) for kind, sock in activated_sockets()]
    if not servers:
        LOG.error('No socket: start the service through ovirt-ovn-metadata-agent-autoscaling.socket or give --listen')
        return 1
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    LOG.info('Serving %s for %s', ', '.join(s.kind for s in servers), settings.url)
    serve(servers, stop)
    return 0


if __name__ == '__main__':
    sys.exit(main())
