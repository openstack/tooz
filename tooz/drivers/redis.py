#    Copyright (C) 2014 Yahoo! Inc. All Rights Reserved.
#
#    Licensed under the Apache License, Version 2.0 (the "License"); you may
#    not use this file except in compliance with the License. You may obtain
#    a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
#    WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
#    License for the specific language governing permissions and limitations
#    under the License.

from __future__ import annotations

from collections.abc import Callable, Iterator
from concurrent import futures
import contextlib
import functools
import itertools
import logging
import string
import threading
import time
from typing import Any, ParamSpec, TypeVar, cast
import uuid

from oslo_utils import netutils
from oslo_utils import strutils
from oslo_utils import versionutils
import redis
from redis import backoff
from redis.commands.core import Script as RedisScript
from redis import exceptions
from redis import retry
from redis import sentinel

import tooz
from tooz import coordination
from tooz import locking
from tooz import utils

LOG = logging.getLogger(__name__)

P = ParamSpec('P')
R = TypeVar('R')


#: Delay before each retry of an operation: a random part of 0.1 s, then of
#: 0.2 s, and so on, up to 1 s.
_RETRY_BACKOFF = backoff.ExponentialWithJitterBackoff(cap=1, base=0.05)


def _retry_on_disconnect(
    retry_timeout: float,
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """Call again after a connection error or a timeout.

    A call is tried again for up to ``retry_timeout`` seconds after its
    first failure. This is the driver's only retry: it turns redis-py's own
    retries off (see RedisDriver._make_client), because they nest.
    Authentication failures, which redis-py reports as connection errors,
    are not retried.
    """

    def inner(func: Callable[P, R]) -> Callable[P, R]:
        @functools.wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            # The time for retries starts at the first failure, so that a
            # first try that waits for a whole socket_timeout does not use
            # it up.
            deadline = None
            failures = 0
            while True:
                try:
                    return func(*args, **kwargs)
                except exceptions.AuthenticationError:
                    # Refused credentials stay refused.
                    raise
                except (
                    exceptions.ConnectionError,
                    exceptions.TimeoutError,
                ) as e:
                    now = time.monotonic()
                    if deadline is None:
                        deadline = now + retry_timeout
                    if now >= deadline:
                        raise
                    failures += 1
                    LOG.debug("Redis connection error, will retry - %s", e)
                    # The delay reaches its cap after a few failures; the
                    # backoff would overflow a float after 1023.
                    delay = _RETRY_BACKOFF.compute(min(failures, 10))
                    time.sleep(min(delay, deadline - now))

        return wrapper

    return inner


def _handle_failures() -> Callable[[Callable[P, R]], Callable[P, R]]:
    """Retry, then translate redis exceptions into tooz exceptions.

    For methods of the driver and of its locks, which retry as the driver's
    ``retry_timeout`` says.
    """

    def inner(func: Callable[P, R]) -> Callable[P, R]:
        @functools.wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            retry_timeout: float = getattr(args[0], 'retry_timeout')
            try:
                return _retry_on_disconnect(retry_timeout)(func)(
                    *args, **kwargs
                )
            except (exceptions.ConnectionError, exceptions.TimeoutError) as e:
                raise coordination.ToozConnectionError(str(e)) from e
            except exceptions.RedisError as e:
                raise coordination.ToozError(str(e)) from e

        return wrapper

    return inner


@contextlib.contextmanager
def _translate_failures() -> Iterator[None]:
    """Translates redis exceptions into tooz exceptions."""
    try:
        yield
    except (exceptions.ConnectionError, exceptions.TimeoutError) as e:
        raise coordination.ToozConnectionError(str(e)) from e
    except exceptions.RedisError as e:
        raise coordination.ToozError(str(e)) from e


class RedisLock(locking.Lock):
    def __init__(
        self,
        coord: RedisDriver,
        client: redis.Redis,
        name: bytes,
        timeout: int,
    ) -> None:
        name = b'%s_%s_lock' % (coord.namespace, utils.to_binary(name))
        super().__init__(name)
        # NOTE(jd) Make sure we don't release and heartbeat at the same time by
        # using a exclusive access lock (LP#1557593)
        self._exclusive_access = threading.Lock()
        self._lock = client.lock(name, timeout=timeout, thread_local=False)  # type: ignore[arg-type]
        self._coord = coord
        self._client = client
        self.retry_timeout = coord.retry_timeout

    @_handle_failures()
    def is_still_owner(self) -> bool:
        lock_tok = self._lock.local.token
        if not lock_tok:
            return False
        owner_tok = self._client.get(self.name)
        return bool(owner_tok == lock_tok)

    @_handle_failures()
    def break_(self) -> bool:
        return bool(self._client.delete(self.name))

    def acquire(
        self,
        blocking: bool | float = True,
        shared: bool = False,
        timeout: float | None = None,
    ) -> bool:
        if shared:
            raise tooz.NotImplemented("not implemented")
        blocking, timeout = utils.convert_blocking(blocking, timeout)
        deadline = None if timeout is None else time.monotonic() + timeout
        # Every try uses the same token: a try whose reply was lost may have
        # taken the lock with it. redis-py would make a new one per call.
        token = uuid.uuid4().hex
        # The lock stores the token as the client encodes it. The encoder is
        # untyped.
        encoder: Any = self._client.get_encoder()
        encoded_token: bytes = encoder.encode(token)
        tries = itertools.count()

        @_retry_on_disconnect(self.retry_timeout)
        def _acquire() -> bool:
            retried = next(tries) > 0
            if retried and self._client.get(self.name) == encoded_token:
                # A failed try took the lock, perhaps long ago. Renew it, so
                # that the caller gets it for the whole lock timeout.
                held_token = self._lock.local.token
                self._lock.local.token = encoded_token
                try:
                    self._lock.reacquire()
                    return True
                except exceptions.LockNotOwnedError:
                    # It expired in the meantime: acquire it again.
                    self._lock.local.token = held_token
                except BaseException:
                    self._lock.local.token = held_token
                    raise
            blocking_timeout = None
            if deadline is not None:
                # A retry waits only for what is left of the timeout.
                blocking_timeout = deadline - time.monotonic()
                if retried and blocking_timeout <= 0:
                    # redis-py would still try once: the time is up.
                    return False
            return bool(
                self._lock.acquire(
                    blocking=blocking,
                    blocking_timeout=blocking_timeout,
                    token=token,
                )
            )

        with _translate_failures():
            acquired = _acquire()
        if acquired:
            with self._exclusive_access:
                self._coord._acquired_locks.add(self)
        return bool(acquired)

    def release(self) -> bool:
        with self._exclusive_access, _translate_failures():
            try:
                # redis-py's release() keeps the token when it fails, so a
                # retry can still release the lock.
                _retry_on_disconnect(self.retry_timeout)(self._lock.release)()
            except exceptions.LockError as e:
                LOG.error("Unable to release lock '%r': %s", self, e)
                return False
            finally:
                self._coord._acquired_locks.discard(self)
            return True

    @_handle_failures()
    def heartbeat(self) -> bool:
        with self._exclusive_access:
            if self.acquired:
                self._lock.reacquire()
                return True
        return False

    @property
    def acquired(self) -> bool:
        return self in self._coord._acquired_locks


class RedisDriver(
    coordination.CoordinationDriverCachedRunWatchers,
    coordination.CoordinationDriverWithExecutor,
):
    """Redis provides a few nice benefits that act as a poormans zookeeper.

    It **is** fully functional and implements all of the coordination
    driver API(s). It stores data into `redis`_ using the provided `redis`_
    API(s) using `msgpack`_ encoded values as needed.

    - Durability (when setup with `AOF`_ mode).
    - Consistent, note that this is still restricted to only
      one redis server, without the recently released redis (alpha)
      clustering > 1 server will not be consistent when partitions
      or failures occur (even redis clustering docs state it is
      not a fully AP or CP solution, which means even with it there
      will still be *potential* inconsistencies).
    - Master/slave failover (when setup with redis `sentinel`_), giving
      some notion of HA (values *can* be lost when a failover transition
      occurs).

    The Redis driver connection URI should look like::

      redis://[USERNAME:PASSWORD@]HOST:PORT
          [?OPTION=VALUE[&OPTION2=VALUE2[&...]]]

    For a list of options recognized by this driver, see the documentation
    for the member CLIENT_ARGS, and to determine the expected types of those
    options see CLIENT_BOOL_ARGS, CLIENT_INT_ARGS, and CLIENT_LIST_ARGS.

    To use a `sentinel`_ the connection URI must point to the sentinel server.
    At connection time the sentinel will be asked for the current IP and port
    of the master and then connect there. The connection URI for sentinel
    should be written as follows::

      redis://<sentinel host>:<sentinel port>?sentinel=<master name>

    Additional sentinel hosts are listed with multiple ``sentinel_fallback``
    parameters as follows::

        redis://<sentinel host>:<sentinel port>?sentinel=<master name>&
          sentinel_fallback=<other sentinel host>:<sentinel port>&
          sentinel_fallback=<other sentinel host>:<sentinel port>&
          sentinel_fallback=<other sentinel host>:<sentinel port>

    The ``ssl``, ``username`` and ``password`` options apply to the Redis
    servers only. Connections to the sentinels use TLS only with
    ``sentinel_ssl=true``, and authenticate only with ``sentinel_username``
    and ``sentinel_password``.

    Further resources/links:

    - http://redis.io/
    - http://redis.io/topics/sentinel
    - http://redis.io/topics/cluster-spec

    An operation that fails with a connection error or a timeout is tried
    again after short random delays, for up to ``retry_timeout`` seconds
    after its first failure. By default, that is a third of the shorter of
    ``membership_timeout`` and ``lock_timeout``; 0 disables retries. An
    authentication failure is not retried. Sentinels that refuse the
    driver's credentials look like Sentinels that know no master, which is
    retried; the first start that finds no master asks the Sentinels, and
    fails at once if they refused. The driver disables redis-py's nested
    retries. Group reads do not use transactions; group writes use atomic
    scripts, so watched transactions cannot bypass this retry budget.

    A try that has started always finishes. For each Sentinel and for the
    server, it can wait up to ``socket_connect_timeout`` to connect and up
    to ``socket_timeout`` for each reply. ``socket_timeout`` defaults to 5
    seconds, and ``socket_connect_timeout`` to ``socket_timeout``. Lock
    acquisition has its own blocking timeout. The retry time does not start
    again within a call, so a blocking acquisition that fails again more
    than ``retry_timeout`` after its first failure is not retried.

    A reply can be lost after Redis applied a write. A retried lock
    acquisition or release keeps its token, so it finds the lock as its
    failed try left it. An acquisition that finds the lock taken by its
    failed try renews it for a whole ``lock_timeout``. If an acquisition
    runs out of retries after a lost reply, Redis can still hold the lock
    with its token until the lock expires, ``lock_timeout`` after it was
    taken. A release whose reply was lost after Redis deleted the key still
    returns False: the retry cannot tell that from a lock that expired or
    passed to another owner. A retried join, leave, group creation or
    deletion that finds its work already done reports success. It logs a
    warning, because another coordinator with the same member ID, or working
    on the same group, may have done it instead.

    General recommendations/usage considerations:

    - When used for locks, run in AOF mode and think carefully about how
      your redis deployment handles losing a server (the clustering support
      is supposed to aid in losing servers, but it is also of unknown
      reliablity and is relatively new, so use at your own risk).

    .. _redis: http://redis.io/
    .. _msgpack: http://msgpack.org/
    .. _sentinel: http://redis.io/topics/sentinel
    .. _AOF: http://redis.io/topics/persistence
    """

    CHARACTERISTICS = (
        coordination.Characteristics.DISTRIBUTED_ACROSS_THREADS,
        coordination.Characteristics.DISTRIBUTED_ACROSS_PROCESSES,
        coordination.Characteristics.DISTRIBUTED_ACROSS_HOSTS,
        coordination.Characteristics.CAUSAL,
    )
    """
    Tuple of :py:class:`~tooz.coordination.Characteristics` introspectable
    enum member(s) that can be used to interogate how this driver works.
    """

    MIN_VERSION = "2.6.0"
    """
    The min redis version that this driver requires to operate with...
    """

    GROUP_EXISTS = b'__created__'
    """
    Redis deletes dictionaries that have no keys in them, which means the
    key will disappear which means we can't tell the difference between
    a group not existing and a group being empty without this key being
    saved...
    """

    #: Value used (with group exists key) to keep a group from disappearing.
    GROUP_EXISTS_VALUE = b'1'

    #: Default namespace for keys when none is provided.
    DEFAULT_NAMESPACE = b'_tooz'

    NAMESPACE_SEP = b':'
    """
    Separator that is used to combine a key with the namespace (to get
    the **actual** key that will be used).
    """

    DEFAULT_ENCODING = 'utf8'
    """
    This is for python3.x; which will behave differently when returned
    binary types or unicode types (redis uses binary internally it appears),
    so to just stick with a common way of doing this, make all the things
    binary (with this default encoding if one is not given and a unicode
    string is provided).
    """

    CLIENT_ARGS = frozenset(
        [
            'db',
            'encoding',
            'socket_keepalive',
            'socket_timeout',
            'socket_connect_timeout',
            'health_check_interval',
            'ssl',
            'ssl_certfile',
            'ssl_keyfile',
            'ssl_ca_certs',
            'sentinel',
            'sentinel_fallback',
            'sentinel_username',
            'sentinel_password',
            'sentinel_ssl',
        ]
    )
    """
    Keys that we allow to proxy from the coordinator configuration into the
    redis client (used to configure the redis client internals so that
    it works as you expect/want it to).

    See: http://redis-py.readthedocs.org/en/latest/#redis.Redis

    See: https://github.com/andymccurdy/redis-py/blob/2.10.3/redis/client.py
    """

    #: Client arguments that are expected/allowed to be lists.
    CLIENT_LIST_ARGS = frozenset(
        [
            'sentinel_fallback',
        ]
    )

    #: Client arguments that are expected to be boolean convertible.
    CLIENT_BOOL_ARGS = frozenset(
        [
            'socket_keepalive',
            'ssl',
            'sentinel_ssl',
        ]
    )

    #: Client arguments that are expected to be int convertible.
    CLIENT_INT_ARGS = frozenset(
        [
            'db',
        ]
    )

    #: Client arguments that are expected to be float convertible.
    CLIENT_FLOAT_ARGS = frozenset(
        [
            'socket_timeout',
            'socket_connect_timeout',
            'health_check_interval',
        ]
    )

    #: Default socket timeout to use when none is provided.
    CLIENT_DEFAULT_SOCKET_TO = 5

    #: Default of the ``timeout`` option, the default membership and lock
    #: timeout.
    DEFAULT_TIMEOUT = 30

    #: String used to keep a key/member alive (until it next expires).
    STILL_ALIVE = b"Not dead!"

    #: Most expired members removed by one script call. This bounds how long
    #: one call blocks the server after a mass expiry.
    PRUNE_BATCH_SIZE = 1000

    SCRIPTS = {
        'create_group': """
-- Extract *all* the variables (so we can easily know what they are)...
local namespaced_group_key = KEYS[1]
local all_groups_key = KEYS[2]
local no_namespaced_group_key = ARGV[1]
if redis.call("exists", namespaced_group_key) == 1 then
    return 0
end
redis.call("sadd", all_groups_key, no_namespaced_group_key)
redis.call("hset", namespaced_group_key,
           "${group_existence_key}", "${group_existence_value}")
return 1
""",
        'delete_group': """
-- Extract *all* the variables (so we can easily know what they are)...
local namespaced_group_key = KEYS[1]
local all_groups_key = KEYS[2]
local no_namespaced_group_key = ARGV[1]
if redis.call("exists", namespaced_group_key) == 0 then
    return -1
end
if redis.call("sismember", all_groups_key, no_namespaced_group_key) == 0 then
    return -2
end
if redis.call("hlen", namespaced_group_key) > 1 then
    return -3
end
-- First remove from the set (then delete the group); if the set removal
-- fails, at least the group will still exist (and can be fixed manually)...
if redis.call("srem", all_groups_key, no_namespaced_group_key) == 0 then
    return -4
end
redis.call("del", namespaced_group_key)
return 1
""",
        'update_capabilities': """
-- Extract *all* the variables (so we can easily know what they are)...
local group_key = KEYS[1]
local member_id = ARGV[1]
local caps = ARGV[2]
if redis.call("exists", group_key) == 0 then
    return -1
end
if redis.call("hexists", group_key, member_id) == 0 then
    return -2
end
redis.call("hset", group_key, member_id, caps)
return 1
""",
        'join_group': """
local group_key = KEYS[1]
local member_id = ARGV[1]
local caps = ARGV[2]
if redis.call("exists", group_key) == 0 then
    return -1
end
return redis.call("hset", group_key, member_id, caps)
""",
        'leave_group': """
local group_key = KEYS[1]
local member_id = ARGV[1]
if redis.call("exists", group_key) == 0 then
    return -1
end
return redis.call("hdel", group_key, member_id)
""",
        'prune_members': """
-- Extract *all* the variables (so we can easily know what they are)...
local group_key = KEYS[1]
local removed = 0
-- KEYS[i + 1] is the liveness key of member ARGV[i]. Remove a member only
-- if that key is still missing: the member may have heartbeated, and
-- rejoined, since the caller read the group.
for i, member_id in ipairs(ARGV) do
    if redis.call("exists", KEYS[i + 1]) == 0 then
        removed = removed + redis.call("hdel", group_key, member_id)
    end
end
return removed
""",
    }
    """`Lua`_ **template** scripts that will be used by various methods (they
    are turned into real scripts and loaded on call into the :func:`.start`
    method).

    .. _Lua: http://www.lua.org
    """

    EXCLUDE_OPTIONS = CLIENT_LIST_ARGS

    def __init__(
        self,
        member_id: bytes,
        parsed_url: netutils.SplitResult,
        options: dict[str, Any],
    ) -> None:
        super().__init__(member_id, parsed_url, options)
        self._parsed_url = parsed_url
        self._encoding = self._options.get('encoding', self.DEFAULT_ENCODING)
        timeout = self._options.get('timeout', self.DEFAULT_TIMEOUT)
        self.timeout = int(timeout)
        self.membership_timeout = float(
            self._options.get('membership_timeout', timeout)
        )
        lock_timeout = self._options.get('lock_timeout', self.timeout)
        self.lock_timeout = int(lock_timeout)
        # By default, a heartbeat that retries still renews the keys before
        # they expire: tooz's Heart beats at half their timeout.
        self.retry_timeout = float(
            self._options.get(
                'retry_timeout',
                min(self.membership_timeout, self.lock_timeout) / 3,
            )
        )
        if self.retry_timeout < 0:
            raise ValueError("retry_timeout must not be negative")
        if 'retry_on_timeout' in self._options:
            LOG.warning(
                'The retry_on_timeout option has no effect. Timeouts are '
                'retried like connection errors, within retry_timeout.'
            )
        namespace = self._options.get('namespace', self.DEFAULT_NAMESPACE)
        self._namespace = utils.to_binary(namespace, encoding=self._encoding)
        self._group_prefix = self._namespace + b"_group"
        self._beat_prefix = self._namespace + b"_beats"
        self._groups = self._namespace + b"_groups"
        self._client: redis.Redis | None = None
        self._sentinel: sentinel.Sentinel | None = None
        self._sentinel_auth_checked = False
        self._acquired_locks: set[RedisLock] = set()
        self._started = False
        self._server_info: dict[str, Any] = {}
        self._scripts: dict[str, RedisScript] = {}

    def _check_fetch_redis_version(
        self, desired_version: str, not_existent: bool = True
    ) -> tuple[bool, str | None]:
        try:
            redis_version = self._server_info['redis_version']
        except KeyError:
            return (not_existent, None)

        if versionutils.is_compatible(
            desired_version, redis_version, same_major=False
        ):
            return (True, redis_version)
        return (False, redis_version)

    @property
    def namespace(self) -> bytes:
        return self._namespace

    @property
    def running(self) -> bool:
        return self._started

    def get_lock(self, name: bytes) -> RedisLock:
        assert self._client is not None
        return RedisLock(self, self._client, name, self.lock_timeout)

    _dumps = staticmethod(utils.dumps)
    _loads = staticmethod(utils.loads)

    @classmethod
    def _parse_sentinel(cls, sentinel: str) -> tuple[str, int]:
        host, port = netutils.parse_host_port(sentinel)
        if host is None or port is None:
            raise ValueError('Malformed sentinel server format')
        return (host, port)

    @classmethod
    def _make_client(
        cls,
        parsed_url: netutils.SplitResult,
        options: dict[str, Any],
        default_socket_timeout: float,
    ) -> tuple[redis.Redis, sentinel.Sentinel | None]:
        kwargs: dict[str, Any] = {}
        if parsed_url.hostname:
            kwargs['host'] = parsed_url.hostname
            if parsed_url.port:
                kwargs['port'] = parsed_url.port
        else:
            if not parsed_url.path:
                raise ValueError("Expected socket path in parsed urls path")
            kwargs['unix_socket_path'] = parsed_url.path
        if parsed_url.username:
            kwargs['username'] = parsed_url.username
        if parsed_url.password:
            kwargs['password'] = parsed_url.password
        for a in cls.CLIENT_ARGS:
            if a not in options:
                continue
            v: Any
            if a in cls.CLIENT_BOOL_ARGS:
                v = strutils.bool_from_string(options[a])
            elif a in cls.CLIENT_LIST_ARGS:
                v = options[a]
            elif a in cls.CLIENT_INT_ARGS:
                v = int(options[a])
            elif a in cls.CLIENT_FLOAT_ARGS:
                v = float(options[a])
            else:
                v = options[a]
            kwargs[a] = v
        if 'socket_timeout' not in kwargs:
            kwargs['socket_timeout'] = default_socket_timeout
        # Connecting waits for the socket timeout too, rather than for
        # redis-py's own default of 5 seconds.
        kwargs.setdefault('socket_connect_timeout', kwargs['socket_timeout'])
        # The driver retries operations itself (see _retry_on_disconnect).
        # redis-py's own retries nest: each connection attempt and each
        # Sentinel lookup retries again, so against a server or Sentinels that
        # stopped answering, one operation could wait for hundreds of socket
        # timeouts.
        kwargs['retry'] = retry.Retry(backoff.NoBackoff(), 0)

        # Ask the sentinel for the current master if there is a
        # sentinel arg.
        if 'sentinel' in kwargs:
            sentinel_hosts = [
                cls._parse_sentinel(fallback)
                for fallback in kwargs.pop('sentinel_fallback', [])
            ]
            sentinel_hosts.insert(0, (kwargs.pop('host'), kwargs.pop('port')))
            sentinel_name = kwargs.pop('sentinel')
            sentinel_kwargs: dict[str, Any] = {}
            # NOTE(tkajinam): Copy socket_* options, according to the logic
            # in redis-py
            for key in kwargs:
                if key.startswith('socket_'):
                    sentinel_kwargs[key] = kwargs[key]
            sentinel_kwargs['retry'] = retry.Retry(backoff.NoBackoff(), 0)
            if kwargs.pop('sentinel_ssl', False):
                sentinel_kwargs['ssl'] = True
                for key in ('ssl_certfile', 'ssl_keyfile', 'ssl_ca_certs'):
                    if key in kwargs:
                        sentinel_kwargs[key] = kwargs[key]
            for key in ('username', 'password'):
                if 'sentinel_' + key in kwargs:
                    sentinel_kwargs[key] = kwargs.pop('sentinel_' + key)
            sentinel_server = sentinel.Sentinel(
                sentinel_hosts, sentinel_kwargs=sentinel_kwargs, **kwargs
            )
            master_client = sentinel_server.master_for(sentinel_name)
            # The master_client is a redis.Redis using a
            # Sentinel managed connection pool.
            return cast(redis.Redis, master_client), sentinel_server
        return redis.Redis(**kwargs), None

    @_handle_failures()
    def _start(self) -> None:
        super()._start()
        try:
            self._client, self._sentinel = self._make_client(
                self._parsed_url, self._options, self.CLIENT_DEFAULT_SOCKET_TO
            )
            # Check connectivity and the server version before publishing
            # this generation of clients.
            try:
                self._server_info = self._client.info()
            except sentinel.MasterNotFoundError:
                self._check_sentinel_auth()
                raise
            # Validate we have a good enough redis version we are connected
            # to so that the basic set of features we support will actually
            # work (instead of blowing up).
            new_enough, redis_version = self._check_fetch_redis_version(
                self.MIN_VERSION
            )
            if not new_enough:
                raise tooz.NotImplemented(
                    f"Redis version >= '{self.MIN_VERSION}' is required; "
                    f"server version is '{redis_version}'"
                )
            tpl_params = {
                'group_existence_value': self.GROUP_EXISTS_VALUE.decode(),
                'group_existence_key': self.GROUP_EXISTS.decode(),
            }
            prepared_scripts = {}
            for name, raw_script_tpl in self.SCRIPTS.items():
                script_tpl = string.Template(raw_script_tpl)
                script = script_tpl.substitute(**tpl_params)
                prepared_scripts[name] = self._client.register_script(script)
            self._scripts = prepared_scripts

            self.heartbeat()
        except BaseException:
            self._close_clients()
            self._server_info = {}
            self._scripts.clear()
            raise
        self._started = True

    def _check_sentinel_auth(self) -> None:
        """Raise if the Sentinels refused the driver's credentials.

        redis-py reports that as MasterNotFoundError, like a failover, which
        is retried. So ask the Sentinels themselves. Do not ask again once
        they did not refuse: an unreachable Sentinel makes this wait as long
        as a lookup does.
        """
        if self._sentinel is None or self._sentinel_auth_checked:
            return
        refused = None
        for client in self._sentinel.sentinels:
            try:
                client.ping()
            except exceptions.AuthenticationError as e:
                refused = e
                continue
            except (exceptions.ConnectionError, exceptions.TimeoutError):
                continue
            except exceptions.ResponseError:
                pass
            # This Sentinel accepted the credentials.
            refused = None
            break
        if refused is not None:
            raise refused
        self._sentinel_auth_checked = True

    def _close_clients(self) -> None:
        # Close the data client and the Sentinel's clients, even if closing
        # one fails.
        clients = [c for c in (self._client, self._sentinel) if c is not None]
        self._client = self._sentinel = None
        for redis_client in clients:
            try:
                redis_client.close()
            except exceptions.RedisError:
                LOG.warning("Unable to close a Redis client", exc_info=True)

    def _encode_beat_id(self, member_id: bytes) -> bytes:
        member_id = utils.to_binary(member_id, encoding=self._encoding)
        return self.NAMESPACE_SEP.join([self._beat_prefix, member_id])

    def _encode_member_id(self, member_id: bytes) -> bytes:
        member_id = utils.to_binary(member_id, encoding=self._encoding)
        if member_id == self.GROUP_EXISTS:
            raise ValueError("Not allowed to use private keys as a member id")
        return member_id

    def _decode_member_id(self, member_id: bytes | str) -> bytes:
        return utils.to_binary(member_id, encoding=self._encoding)

    def _encode_group_leader(self, group_id: bytes) -> bytes:
        group_id = utils.to_binary(group_id, encoding=self._encoding)
        return b"leader_of_" + group_id

    def _encode_group_id(
        self, group_id: bytes, apply_namespace: bool = True
    ) -> bytes:
        group_id = utils.to_binary(group_id, encoding=self._encoding)
        if not apply_namespace:
            return group_id
        return self.NAMESPACE_SEP.join([self._group_prefix, group_id])

    def _decode_group_id(self, group_id: bytes | str) -> bytes:
        return utils.to_binary(group_id, encoding=self._encoding)

    @_handle_failures()
    def heartbeat(self) -> float:
        assert self._client is not None
        beat_id = self._encode_beat_id(self._member_id)
        expiry_ms = max(0, int(self.membership_timeout * 1000.0))
        self._client.psetex(beat_id, time_ms=expiry_ms, value=self.STILL_ALIVE)

        for lock in self._acquired_locks.copy():
            try:
                lock.heartbeat()
            except tooz.ToozError:
                LOG.warning(
                    "Unable to heartbeat lock '%s'", lock, exc_info=True
                )
        return min(self.lock_timeout, self.membership_timeout)

    def _stop(self) -> None:
        while self._acquired_locks:
            lock = self._acquired_locks.pop()
            try:
                lock.release()
            except tooz.ToozError:
                LOG.warning("Unable to release lock '%s'", lock, exc_info=True)
        super()._stop()
        if self._client is not None:
            # Make sure we no longer exist...
            beat_id = self._encode_beat_id(self._member_id)
            try:
                # NOTE(harlowja): this will delete nothing if the key doesn't
                # exist in the first place, which is fine/expected/desired...
                self._client.delete(beat_id)
            except exceptions.RedisError:
                # The key expires by itself.
                LOG.warning(
                    "Unable to delete heartbeat key '%s'",
                    beat_id,
                    exc_info=True,
                )
            # Close both the data and Sentinel clients: cached lock scripts
            # can keep the first client and its Sentinel manager alive.
            self._close_clients()
        self._server_info = {}
        self._scripts.clear()
        self._started = False

    def _submit(
        self, cb: Callable[P, R], *args: P.args, **kwargs: P.kwargs
    ) -> futures.Future[R]:
        if not self._started:
            raise tooz.ToozError("Redis driver has not been started")
        return self._executor.submit(cb, *args, **kwargs)

    def _get_script(self, script_key: str) -> RedisScript:
        try:
            return self._scripts[script_key]
        except KeyError:
            raise tooz.ToozError("Redis driver has not been started")

    @staticmethod
    def _warn_found_done(operation: str, group_id: bytes) -> None:
        LOG.warning(
            "Retried Redis %s of group %r found its work already done: "
            "the reply to a failed try may have been lost, or another "
            "coordinator with the same member ID or group did it first",
            operation,
            group_id,
        )

    def create_group(
        self, group_id: bytes
    ) -> coordination.CoordinatorResult[None]:
        script = self._get_script('create_group')
        tries = itertools.count()

        @_retry_on_disconnect(self.retry_timeout)
        def _create_group(script: RedisScript) -> None:
            retried = next(tries) > 0
            encoded_group = self._encode_group_id(group_id)
            keys = [
                encoded_group,
                self._groups,
            ]
            args = [
                self._encode_group_id(group_id, apply_namespace=False),
            ]
            result = script(keys=keys, args=args)
            result = strutils.bool_from_string(result)
            if not result:
                if not retried:
                    raise coordination.GroupAlreadyExist(group_id)
                # A failed try may have created it already.
                self._warn_found_done('creation', group_id)

        return RedisFutureResult(self._submit(_create_group, script))

    def update_capabilities(
        self, group_id: bytes, capabilities: coordination.Capabilities
    ) -> coordination.CoordinatorResult[None]:
        script = self._get_script('update_capabilities')

        @_retry_on_disconnect(self.retry_timeout)
        def _update_capabilities(script: RedisScript) -> None:
            keys = [
                self._encode_group_id(group_id),
            ]
            args = [
                self._encode_member_id(self._member_id),
                self._dumps(capabilities),
            ]
            result = int(script(keys=keys, args=args))
            if result == -1:
                raise coordination.GroupNotCreated(group_id)
            if result == -2:
                raise coordination.MemberNotJoined(group_id, self._member_id)

        return RedisFutureResult(self._submit(_update_capabilities, script))

    def leave_group(
        self, group_id: bytes
    ) -> coordination.CoordinatorResult[None]:
        encoded_group = self._encode_group_id(group_id)
        encoded_member_id = self._encode_member_id(self._member_id)
        script = self._get_script('leave_group')
        tries = itertools.count()

        @_retry_on_disconnect(self.retry_timeout)
        def _leave_group() -> None:
            retried = next(tries) > 0
            result = int(
                script(keys=[encoded_group], args=[encoded_member_id])
            )
            self._joined_groups.discard(group_id)
            if result == -1:
                raise coordination.GroupNotCreated(group_id)
            if result == 0:
                if not retried:
                    raise coordination.MemberNotJoined(
                        group_id, self._member_id
                    )
                # A failed try may have left the group already.
                self._warn_found_done('leave', group_id)

        return RedisFutureResult(self._submit(_leave_group))

    def _prune_members(
        self, encoded_group: bytes, member_ids: list[bytes]
    ) -> None:
        """Remove members whose liveness key is still missing.

        The script checks each liveness key again, so a member that
        heartbeated after the caller's read is kept. Failures propagate
        to the caller through the group operation's result.
        """
        script = self._get_script('prune_members')
        for start in range(0, len(member_ids), self.PRUNE_BATCH_SIZE):
            batch = member_ids[start : start + self.PRUNE_BATCH_SIZE]
            keys = [encoded_group]
            keys.extend(self._encode_beat_id(m) for m in batch)
            script(keys=keys, args=batch)

    def _get_live_members(
        self, group_id: bytes, with_capabilities: bool
    ) -> dict[bytes, bytes | None]:
        """Read a group's live members without a transaction.

        Watching the group would restart the whole read whenever any member
        joins or leaves, without bound. A plain read can include a member
        that leaves during the read; a caller cannot tell that apart from a
        member that leaves just after the read.

        :returns: live member IDs mapped to their encoded capabilities, or to
            None when ``with_capabilities`` is false
        """
        assert self._client is not None
        encoded_group = self._encode_group_id(group_id)
        # redis-py annotates replies as bytes or str. They are bytes here:
        # the client never sets decode_responses, which CLIENT_ARGS leaves
        # out.
        members: dict[bytes, bytes | None]
        if with_capabilities:
            members = cast(
                dict[bytes, bytes | None], self._client.hgetall(encoded_group)
            )
        else:
            members = dict.fromkeys(
                cast(list[bytes], self._client.hkeys(encoded_group))
            )
        # A hash exists only while it has fields, and a created group always
        # has the group existence field.
        if not members:
            raise coordination.GroupNotCreated(group_id)
        members.pop(self.GROUP_EXISTS, None)
        if not members:
            return {}
        member_ids = list(members)
        beats = self._client.mget(map(self._encode_beat_id, member_ids))
        # Always preserve self (just incase we haven't heartbeated while this
        # call/s was being made...), this does *not* prevent another client
        # from removing this though...
        self_id = self._encode_member_id(self._member_id)
        gone = [
            member_id
            for member_id, beat in zip(member_ids, beats)
            if not beat and member_id != self_id
        ]
        if gone:
            self._prune_members(encoded_group, gone)
            for member_id in gone:
                del members[member_id]
        return members

    def get_members(
        self, group_id: bytes
    ) -> coordination.CoordinatorResult[set[bytes]]:
        @_retry_on_disconnect(self.retry_timeout)
        def _get_members() -> set[bytes]:
            members = self._get_live_members(group_id, False)
            return {self._decode_member_id(m) for m in members}

        return RedisFutureResult(self._submit(_get_members))

    def get_member_capabilities(
        self, group_id: bytes, member_id: bytes
    ) -> coordination.CoordinatorResult[coordination.Capabilities | None]:
        encoded_group = self._encode_group_id(group_id)
        encoded_member_id = self._encode_member_id(member_id)

        @_retry_on_disconnect(self.retry_timeout)
        def _get_member_capabilities() -> coordination.Capabilities | None:
            assert self._client is not None
            # Bytes, as in _get_live_members(), or None if the member is not
            # in the group.
            capabilities = cast(
                bytes | None,
                self._client.hget(encoded_group, encoded_member_id),
            )
            if capabilities is None:
                if not self._client.exists(encoded_group):
                    raise coordination.GroupNotCreated(group_id)
                raise coordination.MemberNotJoined(group_id, member_id)
            # What the member joined or updated with. The API declares a dict
            # or None, but a member that joined with bytes, as with tooz's
            # old default of b'', gets those bytes back.
            return cast(
                coordination.Capabilities | None, self._loads(capabilities)
            )

        return RedisFutureResult(self._submit(_get_member_capabilities))

    def get_members_with_capabilities(
        self, group_id: bytes
    ) -> coordination.CoordinatorResult[
        dict[bytes, coordination.Capabilities | None]
    ]:
        @_retry_on_disconnect(self.retry_timeout)
        def _get_members_with_capabilities() -> dict[
            bytes, coordination.Capabilities | None
        ]:
            members = self._get_live_members(group_id, True)
            # Decode after the reads, so decoding never delays them. Each
            # value read is bytes: encoded capabilities, which can decode to
            # None.
            return {
                self._decode_member_id(m): self._loads(cast(bytes, caps))
                for m, caps in members.items()
            }

        return RedisFutureResult(self._submit(_get_members_with_capabilities))

    def join_group(
        self,
        group_id: bytes,
        capabilities: coordination.Capabilities | None = None,
    ) -> coordination.CoordinatorResult[None]:
        encoded_group = self._encode_group_id(group_id)
        encoded_member_id = self._encode_member_id(self._member_id)
        script = self._get_script('join_group')
        tries = itertools.count()

        @_retry_on_disconnect(self.retry_timeout)
        def _join_group() -> None:
            retried = next(tries) > 0
            result = int(
                script(
                    keys=[encoded_group],
                    args=[encoded_member_id, self._dumps(capabilities)],
                )
            )
            if result == -1:
                raise coordination.GroupNotCreated(group_id)
            if result == 0:
                if not retried:
                    raise coordination.MemberAlreadyExist(
                        group_id, self._member_id
                    )
                # A failed try may have joined already.
                self._warn_found_done('join', group_id)
            self._joined_groups.add(group_id)

        return RedisFutureResult(self._submit(_join_group))

    def delete_group(
        self, group_id: bytes
    ) -> coordination.CoordinatorResult[None]:
        script = self._get_script('delete_group')
        tries = itertools.count()

        @_retry_on_disconnect(self.retry_timeout)
        def _delete_group(script: RedisScript) -> None:
            retried = next(tries) > 0
            keys = [
                self._encode_group_id(group_id),
                self._groups,
            ]
            args = [
                self._encode_group_id(group_id, apply_namespace=False),
            ]
            result = int(script(keys=keys, args=args))
            if result == -1 and retried:
                # A failed try may have deleted it already.
                self._warn_found_done('deletion', group_id)
                return
            if result in (-1, -2):
                raise coordination.GroupNotCreated(group_id)
            if result == -3:
                raise coordination.GroupNotEmpty(group_id)
            if result == -4:
                raise tooz.ToozError(
                    f"Unable to remove '{args[0].decode()}' key from set "
                    f"located at '{keys[-1].decode()}'"
                )
            if result != 1:
                raise tooz.ToozError(
                    f"Internal error, unable to complete group "
                    f"'{group_id.decode('ascii', errors='replace')}' removal"
                )

        return RedisFutureResult(self._submit(_delete_group, script))

    def _destroy_group(self, group_id: bytes) -> None:
        """Should only be used in tests..."""
        assert self._client is not None
        self._client.delete(self._encode_group_id(group_id))

    def get_groups(self) -> coordination.CoordinatorResult[list[bytes]]:
        @_retry_on_disconnect(self.retry_timeout)
        def _get_groups() -> list[bytes]:
            assert self._client is not None
            results = []
            for g in self._client.smembers(self._groups):
                results.append(self._decode_group_id(g))
            return results

        return RedisFutureResult(self._submit(_get_groups))

    def _get_leader_lock(self, group_id: bytes) -> RedisLock:
        name = self._encode_group_leader(group_id)
        return self.get_lock(name)

    def run_elect_coordinator(self) -> None:
        for group_id, hooks in self._hooks_elected_leader.items():
            leader_lock = self._get_leader_lock(group_id)
            if leader_lock.acquire(blocking=False):
                # We got the lock
                hooks.run(
                    coordination.LeaderElected(group_id, self._member_id)
                )

    # TODO(stephenfin): What is the type of the return value?
    def run_watchers(self, timeout: float | None = None) -> list[Any]:
        result = super().run_watchers(timeout=timeout)
        self.run_elect_coordinator()
        return result


RedisFutureResult = functools.partial(
    coordination.CoordinatorResult, failure_translator=_translate_failures
)
