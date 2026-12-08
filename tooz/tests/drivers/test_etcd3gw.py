#
# Copyright 2020 Red Hat, Inc.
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

import typing
from unittest import mock

from testtools import testcase

import tooz.coordination
import tooz.drivers.etcd3gw as etcd3gw_driver
import tooz.tests


class TestEtcd3Gw(testcase.TestCase):
    @mock.patch('etcd3gw.client')
    def test_etcd3gw_client_init(self, mock_etcd3gw_client):
        tooz.coordination.get_coordinator(
            'etcd3+http://',
            tooz.tests.get_random_uuid(),
        )
        mock_etcd3gw_client.assert_called_with(
            host=etcd3gw_driver.Etcd3Driver.DEFAULT_HOST,
            port=etcd3gw_driver.Etcd3Driver.DEFAULT_PORT,
            protocol='http',
            ca_cert=None,
            cert_key=None,
            cert_cert=None,
            api_path=None,
            timeout=etcd3gw_driver.Etcd3Driver.DEFAULT_TIMEOUT,
        )

    @mock.patch('etcd3gw.client')
    def test_etcd3gw_client_init_with_params(self, mock_etcd3gw_client):
        tooz.coordination.get_coordinator(
            'etcd3+https://my_host:666?ca_cert=/my/ca_cert&'
            'cert_key=/my/cert_key&cert_cert=/my/cert_cert&'
            'timeout=42&api_version=v3alpha',
            tooz.tests.get_random_uuid(),
        )
        mock_etcd3gw_client.assert_called_with(
            host='my_host',
            port=666,
            protocol='https',
            ca_cert='/my/ca_cert',
            cert_key='/my/cert_key',
            cert_cert='/my/cert_cert',
            api_path='/v3alpha/',
            timeout=42,
        )

    @mock.patch('etcd3gw.client')
    def test_destroy_group_deletes_group_prefix(self, mock_etcd3gw_client):
        coord = tooz.coordination.get_coordinator(
            'etcd3+http://', tooz.tests.get_random_uuid()
        )

        assert isinstance(coord, etcd3gw_driver.Etcd3Driver)
        coord._destroy_group(b'group')

        mock_etcd3gw_client.return_value.delete_prefix.assert_called_once_with(
            'tooz/groups/group/'
        )
        mock_etcd3gw_client.return_value.delete.assert_not_called()


class TestEtcd3GwLock(testcase.TestCase):
    """A lock is a key with a lease: it is held while the lease lives."""

    def setUp(self):
        super().setUp()
        self.client = mock.patch('etcd3gw.client').start().return_value
        self.addCleanup(mock.patch.stopall)
        self.client.transaction.return_value = {'succeeded': True}
        leases = iter(range(1, 10))
        self.client.lease.side_effect = lambda ttl: mock.Mock(
            id=next(leases), **{'refresh.return_value': ttl}
        )
        self.coord = tooz.coordination.get_coordinator(
            'etcd3+http://',
            tooz.tests.get_random_uuid(),
        )
        self.coord.start(start_heart=False)
        self.addCleanup(self.coord.stop)
        lock = self.coord.get_lock(b'lock')
        assert isinstance(lock, etcd3gw_driver.Etcd3Lock)
        self.lock = lock
        self.assertTrue(self.lock.acquire(blocking=False))
        # The lock's lease, a mock of the client's.
        self.refresh = typing.cast(mock.Mock, self.lock._lease).refresh

    def test_heartbeat_keeps_a_lock_whose_lease_is_refreshed(self):
        self.assertTrue(self.lock.heartbeat())
        self.assertTrue(self.lock.acquired)
        self.refresh.assert_called_once_with()

    def test_heartbeat_tells_a_lock_whose_lease_expired(self):
        # The lease expired before the refresh (etcd out of reach, or the
        # heart late, for longer than the TTL): the key went with it.
        self.refresh.return_value = -1
        self.assertFalse(self.lock.heartbeat())
        self.assertFalse(self.lock.acquired)
        # The coordinator's heartbeat beats it no more.
        self.refresh.reset_mock()
        self.coord.heartbeat()
        self.refresh.assert_not_called()

    def test_the_coordinator_heartbeat_tells_an_expired_lease_too(self):
        self.refresh.return_value = -1
        self.coord.heartbeat()
        self.assertFalse(self.lock.acquired)
