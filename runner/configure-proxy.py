#!/usr/bin/env python3
"""Install a dedicated authenticated, TLS-backed proxy for the V3 runner pool."""
import argparse
import getpass
import json
import os
import pwd
import re
import secrets
import shutil
import socket
import ssl
import subprocess
import time
import tomllib
from pathlib import Path

PROXY_UNIT = 'chaobrain-ci-v3-proxy.service'


def load_settings(path):
    with Path(path).open('rb') as stream:
        settings = tomllib.load(stream)
    for key in ('upstream_host', 'upstream_user', 'local_user', 'runner_name_prefix', 'gost_binary'):
        if not isinstance(settings.get(key), str) or not settings[key] or '\n' in settings[key]:
            raise ValueError(f'invalid proxy setting: {key}')
    for key in ('upstream_port', 'local_port'):
        if type(settings.get(key)) is not int or not 1 <= settings[key] < 65536:
            raise ValueError(f'invalid proxy setting: {key}')
    for key in ('local_user', 'runner_name_prefix'):
        if not re.fullmatch(r'[A-Za-z0-9_.-]+', settings[key]):
            raise ValueError(f'invalid proxy setting: {key}')
    if type(settings.get('runner_count')) is not int or settings['runner_count'] < 1:
        raise ValueError('runner_count must be positive')
    no_proxy = settings.get('no_proxy', [])
    if not isinstance(no_proxy, list) or any(not isinstance(item, str) or '\n' in item or ',' in item for item in no_proxy):
        raise ValueError('no_proxy must be a list of host names or addresses')
    return settings


def write_private(path, content):
    # Replace rather than truncate, so a previous file's permissions cannot leak secrets.
    tmp = path.with_name(f'.{path.name}.{secrets.token_hex(8)}')
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'w') as stream:
        stream.write(content)
    tmp.replace(path)


def systemctl(*args):
    subprocess.run(['systemctl', '--user', *args], check=True)


def v3_worker_active(prefix):
    for proc in Path('/proc').iterdir():
        if not proc.name.isdigit():
            continue
        try:
            if (proc / 'comm').read_text().strip() == 'Runner.Worker' and f'chaobrain-ci-runner@{prefix}-' in (proc / 'cgroup').read_text():
                return True
        except OSError:
            pass
    return False


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, required=True)
    args = parser.parse_args()
    try:
        settings = load_settings(args.config)
    except (OSError, ValueError, KeyError) as error:
        parser.error(str(error))
    upstream = settings['upstream_host']
    upstream_port = settings['upstream_port']
    upstream_user = settings['upstream_user']
    local_port = settings['local_port']
    local_user = settings['local_user']
    prefix = settings['runner_name_prefix']
    runner_units = [f'chaobrain-ci-runner@{prefix}-{i:02}.service' for i in range(1, settings['runner_count'] + 1)]
    user = pwd.getpwuid(os.geteuid())
    if os.geteuid() == 0 or (settings.get('expected_user') and user.pw_name != settings['expected_user']):
        raise SystemExit('Run this installer as the configured ordinary Runner account.')
    if v3_worker_active(prefix):
        raise SystemExit('A V3 job is currently running; wait for it to finish before restarting its runner service.')
    os.umask(0o077)
    os.environ.setdefault('XDG_RUNTIME_DIR', f'/run/user/{user.pw_uid}')
    os.environ.setdefault('DBUS_SESSION_BUS_ADDRESS', f'unix:path=/run/user/{user.pw_uid}/bus')
    home = Path(user.pw_dir)
    private = home / '.config/chaobrain-ci-v3-proxy'
    private.mkdir(mode=0o700, parents=True, exist_ok=True)
    private.chmod(0o700)
    binary = private / 'gost'
    if not binary.is_file():
        source = Path(settings['gost_binary']).expanduser()
        if not source.is_file():
            raise SystemExit(f'Existing GOST binary not found: {source}; install GOST v3 first.')
        shutil.copyfile(source, binary)
        binary.chmod(0o700)
    version = subprocess.run([str(binary), '-V'], capture_output=True, text=True, check=True)
    if not re.search(r'\b3\.\d+', version.stdout + version.stderr):
        raise SystemExit('This configuration requires GOST v3; detected an unsupported version.')
    with socket.create_connection((upstream, upstream_port), timeout=10) as sock:
        with ssl.create_default_context().wrap_socket(sock, server_hostname=upstream) as tls:
            print(f'Upstream TLS verified: {tls.version()}')
    password = getpass.getpass(f'Password for {upstream_user}@{upstream}: ')
    if not password:
        raise SystemExit('No upstream password provided.')
    local_password = secrets.token_hex(32)
    proxy_url = f'http://{local_user}:{local_password}@127.0.0.1:{local_port}'
    config = {
        'services': [{
            'name': 'v3-http-proxy', 'addr': f'127.0.0.1:{local_port}',
            'handler': {'type': 'http', 'chain': 'tls-upstream', 'auth': {'username': local_user, 'password': local_password}},
            'listener': {'type': 'tcp'},
        }],
        'chains': [{'name': 'tls-upstream', 'hops': [{'name': 'upstream-hop', 'nodes': [{
            'name': 'upstream', 'addr': f'{upstream}:{upstream_port}',
            'connector': {'type': 'socks5', 'auth': {'username': upstream_user, 'password': password}},
            'dialer': {'type': 'tls', 'tls': {'secure': True, 'serverName': upstream}},
        }]}]}],
    }
    write_private(private / 'gost.json', json.dumps(config, indent=2) + '\n')
    del password, config
    no_proxy = ','.join(dict.fromkeys(['localhost', '127.0.0.1', '127.0.1.1', '::1', *settings.get('no_proxy', [])]))
    env = {'http_proxy': proxy_url, 'https_proxy': proxy_url, 'HTTP_PROXY': proxy_url, 'HTTPS_PROXY': proxy_url,
           'no_proxy': no_proxy, 'NO_PROXY': no_proxy, 'GIT_TERMINAL_PROMPT': '0',
           'GIT_CONFIG_COUNT': '1', 'GIT_CONFIG_KEY_0': 'http.https://github.com.proxy', 'GIT_CONFIG_VALUE_0': proxy_url}
    write_private(private / 'runner.env', ''.join(f'{k}={v}\n' for k, v in env.items()))
    units = home / '.config/systemd/user'
    units.mkdir(parents=True, exist_ok=True)
    write_private(units / PROXY_UNIT, f'''[Unit]
Description=ChaosBrain CI V3 authenticated SOCKS5-over-TLS proxy
After=network-online.target

[Service]
Type=simple
ExecStart={binary} -C {private / 'gost.json'}
Restart=always
RestartSec=5

[Install]
WantedBy=default.target
''')
    systemctl('daemon-reload')
    systemctl('restart', PROXY_UNIT)
    for _ in range(10):
        try:
            with socket.create_connection(('127.0.0.1', local_port), timeout=1):
                break
        except OSError:
            time.sleep(0.5)
    else:
        raise SystemExit('The dedicated local proxy failed to listen.')
    # Pass the local credential on stdin, not in the command line or log.
    curl_args = ['curl', '-q', '--silent', '--show-error', '--fail', '--output', '/dev/null', '--noproxy', '',
                 '--connect-timeout', '8', '--max-time', '25', 'https://github.com/']
    subprocess.run([*curl_args, '--config', '-'], input=f'proxy = "{proxy_url}"\n', text=True, check=True)
    rejected = subprocess.run([*curl_args, '--proxy', f'http://127.0.0.1:{local_port}'],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if rejected.returncode == 0:
        raise SystemExit('Unexpected: unauthenticated local proxy request succeeded. Runner settings not changed.')
    subprocess.run(['git', 'ls-remote', 'https://github.com/actions/checkout.git', 'HEAD'],
                   env={**os.environ, **env}, check=True, timeout=30)
    # Only the V3 GitHub Runner template receives proxy settings. No global env or remote executor changes.
    drop_in = units / 'chaobrain-ci-runner@.service.d'
    drop_in.mkdir(mode=0o700, exist_ok=True)
    write_private(drop_in / 'v3-proxy.conf', f'''[Unit]
Wants={PROXY_UNIT}
After={PROXY_UNIT}

[Service]
EnvironmentFile={private / 'runner.env'}
''')
    systemctl('daemon-reload')
    systemctl('enable', PROXY_UNIT)
    if v3_worker_active(prefix):
        print(f'Proxy ready; a V3 job has started. Restart the {len(runner_units)} V3 runner units after it finishes.')
        return
    systemctl('restart', *runner_units)
    print('V3 proxy configured, GitHub verified, and V3 runner pool restarted.')


if __name__ == '__main__':
    main()
