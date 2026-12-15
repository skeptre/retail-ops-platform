"""The suite must never reach the internet: a test that downloads from the real server fails when it works."""
import socket

import pytest


def test_a_connection_to_another_machine_is_blocked(no_internet):
    with pytest.raises(OSError, match='blocked in the tests'):
        socket.create_connection(('93.184.216.34', 80), timeout=1)
    assert no_internet == [('93.184.216.34', 80)]
    no_internet.clear()   # the attempt was the point of this test


def test_a_server_on_this_machine_can_still_be_reached():
    with socket.create_server(('127.0.0.1', 0)) as server:
        port = server.getsockname()[1]
        with socket.create_connection(('127.0.0.1', port), timeout=2):
            pass
