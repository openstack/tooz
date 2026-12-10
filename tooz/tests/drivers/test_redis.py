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

import contextlib
import itertools
import time
import types
from typing import Any
from unittest import mock

from redis import client as redis_client
from redis.commands import core as redis_commands
from redis import connection as redis_connection
from redis import exceptions
from redis import sentinel
from testtools import testcase

import tooz
from tooz import coordination
from tooz.drivers import redis as redis_driver
from tooz import tests

# Client methods that group operations use, with or without a transaction.
_CLIENT_METHODS = (
    'transaction',
    'exists',
    'hget',
    'hgetall',
    'hkeys',
    'mget',
    'smembers',
)


class TestRedis(testcase.TestCase):
    # Injected failures are not retried, so tests don't wait out a budget.
    FAKE_URL = "redis://mocked-not-really-localhost?retry_timeout=0"

    def _start_coordinator(
        self, mock_client_cls: Any, member_id: bytes | None = None
    ) -> Any:
        client = mock_client_cls.return_value
        client.info.return_value = {"redis_version": "8.0.0"}
        coordinator = coordination.get_coordinator(
            self.FAKE_URL, member_id or tests.get_random_uuid()
        )
        coordinator.start(start_heart=False)
        return coordinator, client

    @staticmethod
    def _fail_everything(client: Any, failure: Exception) -> None:
        for name in _CLIENT_METHODS:
            getattr(client, name).side_effect = failure
        # Every registered script is this mock.
        client.register_script.return_value.side_effect = failure

    @mock.patch("tooz.drivers.redis.redis.Redis")
    def test_asynchronous_errors_are_translated(self, mock_client_cls):
        coordinator, client = self._start_coordinator(mock_client_cls)
        self.addCleanup(coordinator.stop)
        group = b'group'
        for failure, expected in (
            (
                exceptions.ConnectionError('refused'),
                coordination.ToozConnectionError,
            ),
            (
                exceptions.TimeoutError('timed out'),
                coordination.ToozConnectionError,
            ),
            (exceptions.ResponseError('bad reply'), tooz.ToozError),
        ):
            self._fail_everything(client, failure)
            for result in (
                coordinator.create_group(group),
                coordinator.join_group(group),
                coordinator.update_capabilities(group, {'a': 1}),
                coordinator.leave_group(group),
                coordinator.get_members(group),
                coordinator.get_members_with_capabilities(group),
                coordinator.get_member_capabilities(group, b'member'),
                coordinator.get_groups(),
                coordinator.delete_group(group),
            ):
                error = self.assertRaises(expected, result.get)
                self.assertIs(expected, type(error))
                self.assertIs(failure, error.__cause__)

    @mock.patch("tooz.drivers.redis.redis.Redis")
    def test_reserved_member_id_is_refused_at_once(self, mock_client_cls):
        coordinator, client = self._start_coordinator(
            mock_client_cls, redis_driver.RedisDriver.GROUP_EXISTS
        )
        self.addCleanup(coordinator.stop)
        for method in (coordinator.join_group, coordinator.leave_group):
            self.assertRaises(ValueError, method, b'group')
        client.register_script.return_value.assert_not_called()

    @mock.patch("tooz.drivers.redis.redis.Redis")
    def test_stop_closes_the_client(self, mock_client_cls):
        coordinator, client = self._start_coordinator(mock_client_cls)

        coordinator.stop()

        self.assertFalse(coordinator.is_started)
        client.delete.assert_called_once()
        client.close.assert_called_once_with()

    @mock.patch("tooz.drivers.redis.redis.Redis")
    def _test_stop_releases_resources_on_failure(
        self,
        failure,
        mock_client_cls,
    ):
        coordinator, client = self._start_coordinator(mock_client_cls)
        coordinator._joined_groups.add(b'group')
        self._fail_everything(client, failure)
        client.delete.side_effect = failure

        with self.assertLogs("tooz.drivers.redis", "WARNING"):
            coordinator.stop()

        self.assertFalse(coordinator.is_started)
        self.assertIsNone(coordinator._executor.executor)
        self.assertIsNone(coordinator._client)
        # The stop is not retried, and the pooled connections are released.
        client.delete.assert_called_once()
        client.close.assert_called_once_with()

    def test_stop_releases_resources_when_redis_refuses(self):
        self._test_stop_releases_resources_on_failure(
            exceptions.ConnectionError('refused')
        )

    def test_stop_releases_resources_when_redis_times_out(self):
        self._test_stop_releases_resources_on_failure(
            exceptions.TimeoutError('timed out')
        )

    def _sentinel_driver(self, manager):
        master = manager.master_for.return_value
        master.info.return_value = {"redis_version": "7.0.15"}
        coordinator = coordination.get_coordinator(
            "redis://localhost:26379?sentinel=service", b"member"
        )
        assert isinstance(
            coordinator, coordination.CoordinationDriverWithExecutor
        )
        self.addCleanup(coordinator._executor.stop)
        return coordinator, master

    @mock.patch("tooz.drivers.redis.sentinel.Sentinel")
    def test_stop_closes_all_sentinel_clients(self, sentinel_cls):
        manager = sentinel_cls.return_value
        coordinator, master = self._sentinel_driver(manager)
        coordinator.start()

        coordinator.stop()

        master.close.assert_called_once_with()
        manager.close.assert_called_once_with()

    @mock.patch("tooz.drivers.redis.sentinel.Sentinel")
    def test_failed_start_closes_sentinel_clients(self, sentinel_cls):
        manager = sentinel_cls.return_value
        coordinator, master = self._sentinel_driver(manager)
        # An unsupported server version is not retried.
        master.info.return_value = {"redis_version": "1.0.0"}

        self.assertRaises(tooz.NotImplemented, coordinator.start)

        master.close.assert_called_once_with()
        manager.close.assert_called_once_with()

    @mock.patch("tooz.drivers.redis.sentinel.Sentinel")
    def test_close_error_does_not_skip_sentinel_clients(self, sentinel_cls):
        manager = sentinel_cls.return_value
        coordinator, master = self._sentinel_driver(manager)
        coordinator.start()
        master.close.side_effect = exceptions.ConnectionError("close failed")

        with self.assertLogs("tooz.drivers.redis", "WARNING"):
            coordinator.stop()

        self.assertFalse(coordinator.is_started)
        manager.close.assert_called_once_with()

    @mock.patch("tooz.drivers.redis.sentinel.Sentinel")
    def test_restart_closes_each_sentinel_generation_once(self, sentinel_cls):
        managers = [mock.Mock(), mock.Mock()]
        sentinel_cls.side_effect = managers
        for manager in managers:
            manager.master_for.return_value.info.return_value = {
                "redis_version": "7.0.15"
            }
        coordinator, _ = self._sentinel_driver(managers[0])

        for _ in managers:
            coordinator.start()
            coordinator.stop()

        for manager in managers:
            manager.master_for.return_value.close.assert_called_once_with()
            manager.close.assert_called_once_with()


class TestRedisGroupReads(tests.TestWithCoordinator):
    """Group reads against a real Redis server."""

    def setUp(self):
        super().setUp()
        if not isinstance(self._coord, redis_driver.RedisDriver):
            self.skipTest("Redis driver only")
        self._coord.create_group(self.group_id).get()

    @property
    def _driver(self) -> redis_driver.RedisDriver:
        assert isinstance(self._coord, redis_driver.RedisDriver)
        return self._coord

    @property
    def _client(self) -> Any:
        client = self._driver._client
        assert client is not None
        return client

    def _member(self, capabilities=None, heart=False):
        member_id = tests.get_random_uuid()
        coord = coordination.get_coordinator(self.url, member_id)
        coord.start(start_heart=heart)
        self.addCleanup(coord.stop)
        coord.join_group(self.group_id, capabilities).get()
        return coord, member_id

    def _expire(self, member_id):
        self._client.delete(self._driver._encode_beat_id(member_id))

    def _in_group(self, member_id):
        return self._client.hexists(
            self._driver._encode_group_id(self.group_id), member_id
        )

    def test_group_reads_do_not_watch(self):
        self._member({'n': 1})
        with mock.patch.object(
            redis_client.Pipeline,
            'watch',
            side_effect=AssertionError('group reads must not WATCH'),
        ):
            members = self._coord.get_members(self.group_id).get()
            caps = self._coord.get_members_with_capabilities(
                self.group_id
            ).get()
            own = self._coord.get_member_capabilities(
                self.group_id, next(iter(members - {self.member_id}))
            ).get()
        self.assertEqual(1, len(members))
        self.assertEqual(members, set(caps))
        self.assertEqual({'n': 1}, own)

    def test_concurrent_write_does_not_restart_read(self):
        for n in range(3):
            self._member({'n': n})
        joiner = coordination.get_coordinator(
            self.url, tests.get_random_uuid()
        )
        joiner.start()
        self.addCleanup(joiner.stop)
        decoded: list[bytes] = []
        loads = self._driver._loads

        def decode(blob):
            if not decoded:
                # Another member joins while this read is in progress.
                joiner.join_group(self.group_id, {'n': 'late'}).get()
            decoded.append(blob)
            return loads(blob)

        with mock.patch.object(self._driver, '_loads', decode):
            result = self._coord.get_members_with_capabilities(
                self.group_id
            ).get()

        # Each of the three members was decoded exactly once: the join did
        # not make the read start again.
        self.assertEqual(3, len(decoded))
        self.assertNotIn({'n': 'late'}, list(result.values()))

    def test_expired_member_is_removed(self):
        _, gone = self._member({'n': 1})
        self._expire(gone)

        result = self._coord.get_members_with_capabilities(self.group_id)

        self.assertNotIn(gone, result.get())
        self.assertFalse(self._in_group(gone))

    def test_member_renewed_after_read_is_kept(self):
        late, member_id = self._member({'n': 1})
        self._expire(member_id)
        real_mget = redis_commands.BasicKeyCommands.mget
        renewed: list[bool] = []

        def mget(client, keys, *args):
            values = real_mget(client, keys, *args)
            if not renewed:
                # The member heartbeats after its liveness was read.
                late.heartbeat()
                renewed.append(True)
            return values

        with mock.patch.object(redis_commands.BasicKeyCommands, 'mget', mget):
            first = self._coord.get_members(self.group_id).get()

        self.assertNotIn(member_id, first)
        self.assertTrue(self._in_group(member_id))
        self.assertIn(member_id, self._coord.get_members(self.group_id).get())

    def test_self_is_not_removed(self):
        self._coord.join_group(self.group_id).get()
        self._expire(self.member_id)

        members = self._coord.get_members(self.group_id).get()

        self.assertIn(self.member_id, members)
        self.assertTrue(self._in_group(self.member_id))

    def test_expired_members_removed_in_batches(self):
        gone = [self._member({'n': n})[1] for n in range(5)]
        for member_id in gone:
            self._expire(member_id)
        prune = mock.Mock(wraps=self._driver._scripts['prune_members'])

        with mock.patch.object(self._driver, 'PRUNE_BATCH_SIZE', 2):
            with mock.patch.dict(self._driver._scripts, prune_members=prune):
                members = self._coord.get_members(self.group_id).get()

        self.assertEqual(set(), members)
        batches = [c.kwargs['args'] for c in prune.call_args_list]
        self.assertEqual([2, 2, 1], [len(b) for b in batches])
        self.assertEqual(sorted(gone), sorted(m for b in batches for m in b))
        self.assertFalse(any(self._in_group(m) for m in gone))

    def test_failed_removal_is_translated(self):
        _, gone = self._member({'n': 1})
        self._expire(gone)
        # Fail at once instead of retrying each injected failure.
        self._driver.retry_timeout = 0
        for failure, expected in (
            (
                exceptions.ConnectionError('refused'),
                coordination.ToozConnectionError,
            ),
            (
                exceptions.TimeoutError('timed out'),
                coordination.ToozConnectionError,
            ),
            (exceptions.ResponseError('bad script'), tooz.ToozError),
            (exceptions.ReadOnlyError('read only replica'), tooz.ToozError),
        ):
            for method in ('get_members', 'get_members_with_capabilities'):
                with self.subTest(failure=type(failure), method=method):
                    prune = mock.Mock(side_effect=failure)
                    with mock.patch.dict(
                        self._driver._scripts, prune_members=prune
                    ):
                        result = getattr(self._coord, method)(self.group_id)
                        error = self.assertRaises(expected, result.get)

                    self.assertIs(failure, error.__cause__)
                    prune.assert_called()
                    self.assertTrue(self._in_group(gone))


class _Clock:
    """Stands in for the driver's time module: sleeping advances it."""

    def __init__(self):
        self.now = 0.0

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


class TestRedisRetries(testcase.TestCase):
    def setUp(self):
        super().setUp()
        # Each retry waits one second, on a clock that only sleeping moves.
        self.clock = _Clock()
        for patch in (
            mock.patch.object(redis_driver, "time", self.clock),
            mock.patch.object(
                redis_driver._RETRY_BACKOFF, "compute", return_value=1
            ),
        ):
            patch.start()
            self.addCleanup(patch.stop)

    def _driver(self, url, **kwargs):
        driver = coordination.get_coordinator(url, b"member", **kwargs)
        assert isinstance(driver, redis_driver.RedisDriver)
        self.addCleanup(driver._executor.stop)
        return driver

    def _failed_connections(self):
        """Fail every connection attempt, and list the port of each.

        This replaces redis-py's Connection._connect, which its retries
        call, so the list also counts any retries redis-py makes.
        """
        ports = []

        def connect(connection):
            ports.append(connection.port)
            raise TimeoutError("timed out")

        patch = mock.patch.object(
            redis_connection.Connection, "_connect", connect
        )
        patch.start()
        self.addCleanup(patch.stop)
        return ports

    def test_retry_timeout_option(self):
        # A third of the shorter of the membership and lock timeouts.
        self.assertEqual(10, self._driver("redis://host").retry_timeout)
        driver = self._driver("redis://host?membership_timeout=15")
        self.assertEqual(5, driver.retry_timeout)
        driver = self._driver("redis://host?membership_timeout=120")
        self.assertEqual(10, driver.retry_timeout)
        driver = self._driver("redis://host?retry_timeout=0")
        self.assertEqual(0, driver.retry_timeout)
        self.assertRaises(
            ValueError, self._driver, "redis://host?retry_timeout=-1"
        )
        driver = self._driver("redis://host?retry_timeout=2.5")
        driver._client = mock.Mock()
        self.assertEqual(2.5, driver.get_lock(b"name").retry_timeout)
        # Options passed as arguments are not strings.
        driver = self._driver(
            "redis://host", membership_timeout=15, retry_timeout=1.0
        )
        self.assertEqual(1, driver.retry_timeout)
        self.assertEqual(
            5, self._driver("redis://host", timeout=15).retry_timeout
        )

    def test_socket_timeout_default(self):
        def socket_timeout(url):
            driver = self._driver(url)
            with mock.patch("redis.Redis") as client_class:
                client_class.return_value.info.return_value = {
                    "redis_version": "7.0.15"
                }
                driver.start()
            return client_class.call_args.kwargs["socket_timeout"]

        self.assertEqual(5, socket_timeout("redis://host"))
        # The timeout option is the membership and lock timeout only.
        self.assertEqual(5, socket_timeout("redis://host?timeout=60"))
        self.assertEqual(9, socket_timeout("redis://host?socket_timeout=9"))

    def test_socket_connect_timeout_default(self):
        def connect_timeouts(query):
            """For the server, then with Sentinel for it and the Sentinels."""
            with (
                mock.patch("redis.Redis") as client_class,
                mock.patch("redis.sentinel.Sentinel") as sentinel_class,
            ):
                for url in (
                    f"redis://host?{query}",
                    f"redis://host:26379?sentinel=mymaster&{query}",
                ):
                    driver = self._driver(url)
                    driver._make_client(
                        driver._parsed_url,
                        driver._options,
                        driver.CLIENT_DEFAULT_SOCKET_TO,
                    )
            sentinel_kwargs = sentinel_class.call_args.kwargs
            return [
                client_class.call_args.kwargs["socket_connect_timeout"],
                sentinel_kwargs["socket_connect_timeout"],
                sentinel_kwargs["sentinel_kwargs"]["socket_connect_timeout"],
            ]

        # Connecting waits for the socket timeout, unless told otherwise.
        self.assertEqual([5, 5, 5], connect_timeouts(""))
        self.assertEqual([9, 9, 9], connect_timeouts("socket_timeout=9"))
        self.assertEqual(
            [2, 2, 2],
            connect_timeouts("socket_timeout=9&socket_connect_timeout=2"),
        )

    def test_connection_errors_and_timeouts_are_retried(self):
        driver = self._driver("redis://host?retry_timeout=2.5")
        client = driver._client = mock.Mock()
        client.psetex.side_effect = [
            exceptions.ConnectionError("reset"),
            exceptions.TimeoutError("timed out"),
            None,
        ]
        driver.heartbeat()
        self.assertEqual(3, client.psetex.call_count)
        # Tries at 0, 1, 2 and 2.5 seconds after the first failure.
        client.psetex.reset_mock()
        client.psetex.side_effect = exceptions.ConnectionError("reset")
        start = self.clock.now
        self.assertRaises(coordination.ToozConnectionError, driver.heartbeat)
        self.assertEqual(4, client.psetex.call_count)
        self.assertEqual(2.5, self.clock.now - start)
        # Other errors are not retried.
        client.psetex.reset_mock()
        client.psetex.side_effect = exceptions.ResponseError("wrong type")
        e = self.assertRaises(tooz.ToozError, driver.heartbeat)
        self.assertNotIsInstance(e, coordination.ToozConnectionError)
        self.assertEqual(1, client.psetex.call_count)

    def test_authentication_failures_are_not_retried(self):
        driver = self._driver("redis://host")
        client = driver._client = mock.Mock()
        failure = exceptions.AuthenticationError("invalid password")
        client.psetex.side_effect = failure
        e = self.assertRaises(
            coordination.ToozConnectionError, driver.heartbeat
        )
        self.assertIs(failure, e.__cause__)
        self.assertEqual(1, client.psetex.call_count)
        # Other connection errors still are.
        client.psetex.reset_mock()
        client.psetex.side_effect = [
            exceptions.BusyLoadingError("loading"),
            None,
        ]
        driver.heartbeat()
        self.assertEqual(2, client.psetex.call_count)

    @contextlib.contextmanager
    def _sentinels_without_master(self, pings):
        """Give a driver Sentinels that find no master at first.

        ``pings`` is what each Sentinel answers to every PING. Yields the
        driver, and the mocks of the Sentinel clients and of the master
        client.
        """
        no_master = sentinel.MasterNotFoundError("No master found")
        with mock.patch("tooz.drivers.redis.sentinel.Sentinel") as cls:
            manager = cls.return_value
            manager.sentinels = [
                mock.Mock(**{"ping.side_effect": itertools.repeat(ping)})
                for ping in pings
            ]
            master = manager.master_for.return_value
            master.info.side_effect = [
                no_master,
                no_master,
                {"redis_version": "7.0.15"},
            ]
            driver = self._driver("redis://host:26379?sentinel=mymaster")
            yield driver, manager.sentinels, master

    def test_refused_sentinel_credentials_are_not_retried(self):
        refused = exceptions.AuthenticationError("invalid password")
        with self._sentinels_without_master(
            [exceptions.ConnectionError("refused"), refused, refused]
        ) as (driver, _sentinels, master):
            # Every start fails at its first try.
            for tries in (1, 2):
                e = self.assertRaises(
                    coordination.ToozConnectionError, driver.start
                )
                self.assertIs(refused, e.__cause__)
                self.assertEqual(tries, master.info.call_count)
        self.assertEqual(0, self.clock.now)

    def test_missing_master_is_retried(self):
        # During a failover, the Sentinels answer but know no master. One
        # Sentinel that accepts the credentials is enough, and they are
        # asked only once.
        with self._sentinels_without_master(
            [
                exceptions.AuthenticationError("invalid password"),
                exceptions.TimeoutError("timed out"),
                True,
                True,
            ]
        ) as (driver, sentinels, master):
            driver.start()
            self.addCleanup(driver.stop)
        self.assertEqual(3, master.info.call_count)
        self.assertEqual(2, self.clock.now)
        self.assertEqual(
            [1, 1, 1, 0], [client.ping.call_count for client in sentinels]
        )

    def test_zero_retry_timeout_does_not_retry(self):
        for driver in (
            self._driver("redis://host?retry_timeout=0"),
            self._driver("redis://host", retry_timeout=0),
        ):
            client = driver._client = mock.Mock()
            client.psetex.side_effect = exceptions.ConnectionError("reset")
            self.assertRaises(
                coordination.ToozConnectionError, driver.heartbeat
            )
            self.assertEqual(1, client.psetex.call_count)

    def test_long_outages_keep_the_backoff_in_range(self):
        # The real backoff, which would overflow a float after 1023
        # failures: about 17 minutes of refused connections.
        backoff = redis_driver._RETRY_BACKOFF
        compute = type(backoff).compute
        driver = self._driver("redis://host?retry_timeout=3600")
        client = driver._client = mock.Mock()
        refused = exceptions.ConnectionError("refused")
        client.psetex.side_effect = [refused] * 1100 + [None]
        with mock.patch.object(
            backoff, "compute", side_effect=lambda n: compute(backoff, n)
        ):
            driver.heartbeat()
        self.assertEqual(1101, client.psetex.call_count)

    def test_retry_on_timeout_is_not_passed_on(self):
        # It has no effect, and redis-py deprecates it.
        with self.assertLogs('tooz.drivers.redis', level='WARNING'):
            driver = self._driver("redis://host?retry_on_timeout=true")
        with mock.patch("redis.Redis") as client_class:
            client_class.return_value.info.return_value = {
                "redis_version": "7.0.15"
            }
            driver.start()
        self.assertNotIn("retry_on_timeout", client_class.call_args.kwargs)

    def test_lock_operations_are_retried(self):
        driver = self._driver("redis://host")
        client = driver._client = mock.Mock()
        client.delete.side_effect = [exceptions.ConnectionError("reset"), 1]
        self.assertTrue(driver.get_lock(b"name").break_())
        self.assertEqual(2, client.delete.call_count)

    def _held_lock(self, driver):
        """Return a lock held with the token b"ours", and its release script.

        The lock is redis-py's own, on a client that never connects: only
        the script that releases it in Redis is a mock.
        """
        client = driver._client = redis_client.Redis()
        self.addCleanup(client.close)
        lock = driver.get_lock(b"name")
        lock._lock.local.token = b"ours"
        release_script = lock._lock.lua_release = mock.Mock()
        driver._acquired_locks.add(lock)
        return lock, release_script

    def test_release_retries_with_the_token(self):
        driver = self._driver("redis://host")
        lock, release_script = self._held_lock(driver)
        release_script.side_effect = [exceptions.ConnectionError("reset"), 1]
        self.assertTrue(lock.release())
        # The retry released the lock with the same token.
        self.assertEqual(
            [[b"ours"]] * 2,
            [call.kwargs["args"] for call in release_script.call_args_list],
        )
        self.assertIsNone(lock._lock.local.token)
        self.assertFalse(lock.acquired)

    def test_release_keeps_a_new_owners_token(self):
        driver = self._driver("redis://host")
        lock, release_script = self._held_lock(driver)

        def acquired_meanwhile(keys, args, client):
            lock._lock.local.token = b"theirs"
            return 1

        release_script.side_effect = acquired_meanwhile
        self.assertTrue(lock.release())
        self.assertEqual(b"theirs", lock._lock.local.token)

    def test_acquire_retries_with_the_token(self):
        driver = self._driver("redis://host")
        client = driver._client = mock.Mock()
        # The client's encoding, which need not be UTF-8.
        encoder = client.get_encoder.return_value
        encoder.encode.side_effect = lambda value: value.encode("utf-16")
        lock = driver.get_lock(b"name")
        lock._lock = mock.Mock(local=types.SimpleNamespace(token=None))
        tokens = []

        def lost_reply(blocking, blocking_timeout, token):
            # The lock was taken, but the reply was lost.
            tokens.append(token)
            client.get.return_value = token.encode("utf-16")
            raise exceptions.ConnectionError("reset")

        lock._lock.acquire.side_effect = lost_reply
        self.assertTrue(lock.acquire(blocking=False))
        # The retry found the lock held with its token, and renewed it.
        self.assertEqual(1, lock._lock.acquire.call_count)
        lock._lock.reacquire.assert_called_once_with()
        self.assertEqual(tokens[0].encode("utf-16"), lock._lock.local.token)
        self.assertTrue(lock.acquired)

    def test_acquire_retry_acquires_again_after_expiry(self):
        driver = self._driver("redis://host")
        client = driver._client = mock.Mock()
        client.get_encoder.return_value.encode.side_effect = str.encode
        lock = driver.get_lock(b"name")
        lock._lock = mock.Mock(local=types.SimpleNamespace(token=None))
        tokens = []

        def acquire(blocking, blocking_timeout, token):
            tokens.append((token, lock._lock.local.token))
            if len(tokens) == 1:
                # The lock was taken, but the reply was lost.
                client.get.return_value = token.encode()
                raise exceptions.ConnectionError("reset")
            return True

        lock._lock.acquire.side_effect = acquire
        # The lock expires before the retry can renew it. One renewal fails
        # to connect first.
        lock._lock.reacquire.side_effect = [
            exceptions.ConnectionError("reset"),
            exceptions.LockNotOwnedError("expired"),
        ]
        self.assertTrue(lock.acquire(blocking=False))
        self.assertEqual(2, lock._lock.reacquire.call_count)
        # The last try acquired the lock again, with the same token, and
        # without leaving the token of the lost lock in place.
        self.assertEqual(
            [(tokens[0][0], None)] * 2,
            tokens,
        )
        self.assertTrue(lock.acquired)

    def test_acquire_retry_waits_only_for_the_rest(self):
        driver = self._driver("redis://host")
        client = driver._client = mock.Mock()
        client.get.return_value = None
        lock = driver.get_lock(b"name")
        lock._lock = mock.Mock(local=types.SimpleNamespace(token=None))
        timeouts = []

        def acquire(blocking, blocking_timeout, token):
            timeouts.append(blocking_timeout)
            if len(timeouts) == 1:
                self.clock.sleep(4)
                raise exceptions.ConnectionError("reset")
            return True

        lock._lock.acquire.side_effect = acquire
        self.assertTrue(lock.acquire(blocking=10))
        # 4 seconds waiting, then 1 second before the retry.
        self.assertEqual([10, 5], timeouts)

    def test_acquire_retry_after_the_timeout_gives_up(self):
        driver = self._driver("redis://host")
        client = driver._client = mock.Mock()
        client.get.return_value = None
        lock = driver.get_lock(b"name")
        lock._lock = mock.Mock(local=types.SimpleNamespace(token=None))

        def acquire(blocking, blocking_timeout, token):
            self.clock.sleep(4)
            raise exceptions.ConnectionError("reset")

        lock._lock.acquire.side_effect = acquire
        self.assertFalse(lock.acquire(blocking=3))
        # The retry found the lock free, and made no try after the timeout.
        self.assertEqual(1, lock._lock.acquire.call_count)
        self.assertFalse(lock.acquired)

    def test_group_operations_are_retried(self):
        driver = self._driver("redis://host")
        client = driver._client = mock.Mock()
        driver._executor.start()
        driver._started = True
        client.smembers.side_effect = [
            exceptions.TimeoutError("timed out"),
            [b"group"],
        ]
        self.assertEqual([b"group"], driver.get_groups().get())
        self.assertEqual(2, client.smembers.call_count)

    def test_one_connection_per_try(self):
        ports = self._failed_connections()
        driver = self._driver("redis://host?retry_timeout=2")
        self.assertRaises(coordination.ToozConnectionError, driver.start)
        # Three tries; redis-py does not retry within a try.
        self.assertEqual(3, len(ports))

    def test_one_round_of_sentinels_per_try(self):
        ports = self._failed_connections()
        driver = self._driver(
            "redis://host:26379?sentinel=mymaster&retry_timeout=1"
            "&sentinel_fallback=host:26380&sentinel_fallback=host:26381"
        )
        self.assertRaises(coordination.ToozConnectionError, driver.start)
        # Each of the two tries asks each Sentinel once for the master. The
        # first also asks each, once, whether it refused the credentials.
        self.assertEqual(
            [3, 3, 3], [ports.count(port) for port in (26379, 26380, 26381)]
        )


class TestRedisWriteRetries(tests.TestWithCoordinator):
    def setUp(self):
        super().setUp()
        if not isinstance(self._coord, redis_driver.RedisDriver):
            self.skipTest("Redis driver only")
        self._coord.retry_timeout = 0
        self._coord.create_group(self.group_id).get()

    @contextlib.contextmanager
    def _lost_reply(self, command):
        """Lose the reply of the next command so named, after it ran."""
        parse = redis_client.Redis.parse_response
        lost: list[str] = []

        def parse_response(client, connection, name, **kwargs):
            response = parse(client, connection, name, **kwargs)
            if name == command and not lost:
                lost.append(name)
                raise exceptions.ConnectionError("reply lost")
            return response

        assert isinstance(self._coord, redis_driver.RedisDriver)
        self._coord.retry_timeout = 1
        with mock.patch.object(
            redis_client.Redis, "parse_response", parse_response
        ):
            yield
        self.assertEqual([command], lost)

    def test_group_writes_do_not_watch(self):
        with mock.patch.object(
            redis_client.Pipeline,
            "watch",
            side_effect=AssertionError("group writes must not WATCH"),
        ):
            self._coord.join_group(self.group_id).get()
            self._coord.leave_group(self.group_id).get()

    def _assert_write_failure_is_bounded(self, method, failure):
        parse = redis_client.Redis.parse_response
        attempts = []

        def parse_response(client, connection, command, **kwargs):
            response = parse(client, connection, command, **kwargs)
            if command in ("EXISTS", "EVALSHA"):
                # Drop a real response after WATCH on the old implementation,
                # or after the atomic script on the new implementation.
                attempts.append(command)
                time.sleep(0.005)
                raise failure
            return response

        result = None
        try:
            with mock.patch.object(
                redis_client.Redis, "parse_response", parse_response
            ):
                result = method(self.group_id)
                error = self.assertRaises(
                    coordination.ToozConnectionError, result.get, timeout=0.5
                )
                self.assertIs(failure, error.__cause__)
                self.assertTrue(result.done())
                self.assertEqual(1, len(attempts))
        finally:
            # A failing old implementation must be allowed to leave its
            # infinite transaction loop before the executor is stopped.
            if result is not None:
                try:
                    result.get(timeout=2)
                except tooz.ToozError:
                    pass

    def test_join_timeout_is_bounded(self):
        self._assert_write_failure_is_bounded(
            self._coord.join_group, exceptions.TimeoutError("reply lost")
        )

    def test_leave_disconnect_is_bounded(self):
        self._coord.join_group(self.group_id).get()
        self._assert_write_failure_is_bounded(
            self._coord.leave_group, exceptions.ConnectionError("reply lost")
        )

    def test_retried_join_and_leave_report_success(self):
        with self._lost_reply("EVALSHA"):
            self._coord.join_group(self.group_id).get()
        self.assertIn(self.group_id, self._coord._joined_groups)
        members = self._coord.get_members(self.group_id).get()
        self.assertIn(self.member_id, members)
        with self._lost_reply("EVALSHA"):
            self._coord.leave_group(self.group_id).get()
        self.assertNotIn(self.group_id, self._coord._joined_groups)
        members = self._coord.get_members(self.group_id).get()
        self.assertNotIn(self.member_id, members)

    def test_first_tries_still_raise(self):
        self._coord.join_group(self.group_id).get()
        self.assertRaises(
            coordination.MemberAlreadyExist,
            self._coord.join_group(self.group_id).get,
        )
        # The member is still this coordinator's to leave.
        self.assertIn(self.group_id, self._coord._joined_groups)
        self._coord.leave_group(self.group_id).get()
        self.assertRaises(
            coordination.MemberNotJoined,
            self._coord.leave_group(self.group_id).get,
        )
        self.assertNotIn(self.group_id, self._coord._joined_groups)

    def test_failed_join_is_not_left_on_stop(self):
        # A second coordinator with the same member ID.
        other = coordination.get_coordinator(self.url, self.member_id)
        other.start()
        self._coord.join_group(self.group_id).get()
        self.assertRaises(
            coordination.MemberAlreadyExist,
            other.join_group(self.group_id).get,
        )
        # stop() leaves every group the coordinator joined.
        other.stop()
        members = self._coord.get_members(self.group_id).get()
        self.assertIn(self.member_id, members)

    def test_retried_create_and_delete_report_success(self):
        group = self.group_id + b"-2"
        with self._lost_reply("EVALSHA"):
            self._coord.create_group(group).get()
        self.assertIn(group, self._coord.get_groups().get())
        with self._lost_reply("EVALSHA"):
            self._coord.delete_group(group).get()
        self.assertNotIn(group, self._coord.get_groups().get())

    def test_retry_that_finds_its_work_done_warns(self):
        group = self.group_id + b"-2"
        for operation in (
            self._coord.create_group,
            self._coord.join_group,
            self._coord.leave_group,
            self._coord.delete_group,
        ):
            with (
                self._lost_reply("EVALSHA"),
                self.assertLogs("tooz.drivers.redis", "WARNING") as logs,
            ):
                operation(group).get()
            [message] = logs.output
            self.assertIn(repr(group), message)
            self.assertIn("may have been lost", message)
            self.assertIn("same member ID", message)

    def test_retried_reads_and_updates_succeed(self):
        # Each operation retries by its own decorator.
        self._coord.join_group(self.group_id, {"v": 1}).get()
        with self._lost_reply("EVALSHA"):
            self._coord.update_capabilities(self.group_id, {"v": 2}).get()
        with self._lost_reply("HGET"):
            caps = self._coord.get_member_capabilities(
                self.group_id, self.member_id
            ).get()
        self.assertEqual({"v": 2}, caps)
        with self._lost_reply("HKEYS"):
            members = self._coord.get_members(self.group_id).get()
        self.assertIn(self.member_id, members)
        with self._lost_reply("HGETALL"):
            with_caps = self._coord.get_members_with_capabilities(
                self.group_id
            ).get()
        self.assertEqual({"v": 2}, with_caps[self.member_id])

    def test_retried_acquire_after_a_lost_reply(self):
        with self._lost_reply("SET"):
            lock = self._coord.get_lock(tests.get_random_uuid())
            self.assertTrue(lock.acquire(blocking=False))
        self.assertTrue(lock.is_still_owner())
        self.assertTrue(lock.release())

    @contextlib.contextmanager
    def _lost_reply_then(self, change):
        """Lose the reply to SET, then change the lock as the retry looks.

        ``change`` is the name of a client method, called with the lock's
        key and the further arguments.
        """
        method, *args = change
        with self._lost_reply("SET"):
            lock = self._coord.get_lock(tests.get_random_uuid())
            assert isinstance(lock, redis_driver.RedisLock)
            get = lock._client.get

            def get_then_change(name):
                value = get(name)
                getattr(lock._client, method)(name, *args)
                return value

            with mock.patch.object(lock._client, "get", get_then_change):
                yield lock

    def _assert_whole_timeout(self, lock):
        assert isinstance(self._coord, redis_driver.RedisDriver)
        remaining = lock._client.pttl(lock.name)
        self.assertGreater(remaining, self._coord.lock_timeout * 1000 - 500)

    def test_retried_acquire_renews_the_lock(self):
        # The retry comes late: the lock is about to expire.
        with self._lost_reply_then(("pexpire", 500)) as lock:
            self.assertTrue(lock.acquire(blocking=False))
        self._assert_whole_timeout(lock)
        self.assertTrue(lock.release())

    def test_retried_acquire_after_the_lock_expired(self):
        # The lock expires just after the retry found it.
        with self._lost_reply_then(("delete",)) as lock:
            self.assertTrue(lock.acquire(blocking=False))
        self.assertTrue(lock.is_still_owner())
        self._assert_whole_timeout(lock)
        self.assertTrue(lock.release())
