"""
Zendesk ended Incremental API access for third-party apps. These tests run
discovery and every stream that used an incremental endpoint against a fake
Zendesk, and check that:

* no request goes to an incremental, cursor export, sample or search endpoint;
* each stream reads the replacement list endpoint newest-first and stops at
  the bookmark;
* the bookmark moves only when a run finishes, and an interrupted run resumes
  without emitting the same range again.
"""
import datetime
import json
from unittest.mock import MagicMock, patch
from urllib.parse import urlparse

import pytest
import pytz
import requests

from tap_zendesk import http, streams
from tap_zendesk.discover import discover_streams
from tap_zendesk.streams import STREAMS, Tickets, Users, Organizations
from tap_zendesk.streams_help_center import Articles
from tap_zendesk.streams_support import TicketMetricEvents, UserIdentities
from tap_zendesk.sync import CHECKPOINT_SENTINEL

CONFIG = {'subdomain': 'acme', 'access_token': 'tok', 'start_date': '2026-01-01T00:00:00Z'}
BLOCKED_PATH_PARTS = ('incremental', '/search', '/sample', 'cursor.json', '/export')

BLOCKED_BODY = {"errors": [{"code": "IncrementalApiBlocked",
                            "title": "Third-party client blocked from incremental API access"}]}


def _response(status, body, headers=None):
    response = requests.models.Response()
    response.status_code = status
    response.headers.update(headers or {})
    response._content = json.dumps(body).encode()  # pylint: disable=protected-access
    return response


class FakeZendesk():
    """Routes requests.get calls. Incremental endpoints answer the way Zendesk now does."""

    def __init__(self, routes=None):
        self.routes = routes or {}
        self.calls = []

    def __call__(self, url, params=None, headers=None, timeout=None):
        self.calls.append((url, dict(params or {})))
        path = urlparse(url).path
        if any(part in path for part in BLOCKED_PATH_PARTS):
            return _response(403, BLOCKED_BODY)
        handler = self.routes.get(path)
        if handler is None:
            return _response(200, {'meta': {'has_more': False}})
        return handler(dict(params or {}))

    def paths(self):
        return [urlparse(url).path for url, _ in self.calls]


def _pages(key, records, page_size=2, extra=None):
    """A handler serving `records` in cursor pages, in the order given."""
    def handler(params):
        start = int(params.get('page[after]') or 0)
        chunk = records[start:start + page_size]
        has_more = start + page_size < len(records)
        body = {key: [dict(r) for r in chunk],
                'meta': {'has_more': has_more, 'after_cursor': str(start + page_size) if has_more else None}}
        if extra:
            body.update(extra(chunk))
        return _response(200, body)
    return handler


def _assert_no_blocked_calls(fake):
    for path in fake.paths():
        assert not any(part in path for part in BLOCKED_PATH_PARTS), path


def _instance(cls, config=None):
    stream = cls(client=MagicMock(), config=dict(config or CONFIG))
    stream.stream = MagicMock(tap_stream_id=cls.name)
    return stream


def _records(emitted, stream_name):
    return [r for s, r in emitted if s is not CHECKPOINT_SENTINEL and s.tap_stream_id == stream_name]


def _state(stream_name, key, value):
    return {'bookmarks': {stream_name: {key: value}}}


@pytest.fixture
def fake_zendesk():
    fake = FakeZendesk()
    with patch('tap_zendesk.http.requests.get', side_effect=fake), patch('tap_zendesk.http.sleep'):
        yield fake


def _discovery_client():
    client = MagicMock()
    client.organizations._query_zendesk.return_value = []
    client.user_fields.return_value = []
    client.ticket_forms.return_value = []
    client.sla_policies.return_value = []
    return client


def test_discovery_calls_no_incremental_endpoint(fake_zendesk):
    discovered = discover_streams(_discovery_client(), dict(CONFIG))

    assert sorted(s['tap_stream_id'] for s in discovered) == sorted(STREAMS.keys())
    _assert_no_blocked_calls(fake_zendesk)
    paths = fake_zendesk.paths()
    for expected in ('/api/v2/tickets', '/api/v2/users', '/api/v2/organizations', '/api/v2/help_center/articles'):
        assert expected in paths


def test_discovery_survives_millisecond_start_date(fake_zendesk):
    config = dict(CONFIG, start_date='2025-01-01T06:00:00.000Z')
    discover_streams(_discovery_client(), config)
    _assert_no_blocked_calls(fake_zendesk)


USERS = [
    {'id': 3, 'updated_at': '2026-03-03T00:00:00Z'},
    {'id': 2, 'updated_at': '2026-03-02T00:00:00Z'},
    {'id': 1, 'updated_at': '2026-02-01T00:00:00Z'},
    {'id': 0, 'updated_at': '2026-01-01T00:00:00Z'},
]


def test_users_read_newest_first_and_stop_at_the_bookmark(fake_zendesk):
    fake_zendesk.routes['/api/v2/users'] = _pages('users', USERS, page_size=1)
    state = _state('users', 'updated_at', '2026-03-01T00:00:00Z')

    emitted = list(_instance(Users).sync(state))

    assert [u['id'] for u in _records(emitted, 'users')] == [3, 2]
    _assert_no_blocked_calls(fake_zendesk)
    first_params = fake_zendesk.calls[0][1]
    assert first_params['sort'] == '-updated_at'
    assert first_params['page[size]'] == 100
    # Page 3 holds the first record older than the bookmark; page 4 is never read.
    assert len(fake_zendesk.calls) == 3
    assert state['bookmarks']['users'] == {'updated_at': '2026-03-03T00:00:00.000000Z'}


def test_bookmark_is_capped_at_the_run_start():
    """A record stamped later than the run started must not push the bookmark past it."""
    future = (datetime.datetime.now(pytz.UTC) + datetime.timedelta(days=1)).strftime('%Y-%m-%dT%H:%M:%SZ')
    fake = FakeZendesk({'/api/v2/users': _pages('users', [{'id': 9, 'updated_at': future}] + USERS)})
    state = _state('users', 'updated_at', '2026-03-01T00:00:00Z')
    with patch('tap_zendesk.http.requests.get', side_effect=fake):
        list(_instance(Users).sync(state))

    bookmark = streams.utils.strptime_with_tz(state['bookmarks']['users']['updated_at'])
    assert bookmark <= datetime.datetime.now(pytz.UTC)
    assert bookmark > streams.utils.strptime_with_tz('2026-03-03T00:00:00Z')


def test_no_changes_leaves_the_bookmark_alone(fake_zendesk):
    fake_zendesk.routes['/api/v2/users'] = _pages('users', USERS)
    state = _state('users', 'updated_at', '2026-06-01T00:00:00Z')

    emitted = list(_instance(Users).sync(state))

    assert _records(emitted, 'users') == []
    assert state['bookmarks']['users'] == {'updated_at': '2026-06-01T00:00:00Z'}


def test_refused_sort_falls_back_to_reading_everything(fake_zendesk):
    records_by_id = [USERS[2], USERS[0], USERS[3], USERS[1]]
    serve = _pages('users', records_by_id)

    def handler(params):
        if 'sort' in params:
            return _response(400, {'error': 'InvalidPaginationParameter'})
        return serve(params)
    fake_zendesk.routes['/api/v2/users'] = handler
    state = _state('users', 'updated_at', '2026-03-01T00:00:00Z')

    emitted = list(_instance(Users).sync(state))

    assert sorted(u['id'] for u in _records(emitted, 'users')) == [2, 3]
    assert state['bookmarks']['users'] == {'updated_at': '2026-03-03T00:00:00.000000Z'}
    assert 'resume_newest' not in state['bookmarks']['users']


def test_unsorted_response_never_stops_early(fake_zendesk):
    """If Zendesk ignores the sort, the tap notices before stopping and reads every page.

    The first page holds a record older than the bookmark, but the page is
    out of order, so the run must not stop there."""
    unsorted = [USERS[1], USERS[2], USERS[0], USERS[3], {'id': 7, 'updated_at': '2026-03-05T00:00:00Z'}]
    fake_zendesk.routes['/api/v2/users'] = _pages('users', unsorted, page_size=3)
    state = _state('users', 'updated_at', '2026-03-01T00:00:00Z')

    emitted = list(_instance(Users).sync(state))

    assert sorted(u['id'] for u in _records(emitted, 'users')) == [2, 3, 7]
    assert state['bookmarks']['users'] == {'updated_at': '2026-03-05T00:00:00.000000Z'}


def test_interrupted_run_keeps_the_bookmark_and_resumes_without_duplicates():
    records = [
        {'id': 5, 'updated_at': '2026-03-05T00:00:00Z'},
        {'id': 4, 'updated_at': '2026-03-04T00:00:00Z'},
        {'id': 3, 'updated_at': '2026-03-03T00:00:00Z'},
        {'id': 2, 'updated_at': '2026-03-02T00:00:00Z'},
        {'id': 1, 'updated_at': '2026-02-01T00:00:00Z'},
    ]
    serve = _pages('organizations', records, page_size=2)
    fail = {'on': True}

    def flaky(params):
        if fail['on'] and params.get('page[after]') == '2':
            return _response(404, {'error': 'gone'})
        return serve(params)

    fake = FakeZendesk({'/api/v2/organizations': flaky})
    state = _state('organizations', 'updated_at', '2026-03-01T00:00:00Z')
    with patch('tap_zendesk.http.requests.get', side_effect=fake):
        first_run = []
        with pytest.raises(http.ZendeskNotFoundError):
            for item in _instance(Organizations).sync(state):
                first_run.append(item)
        assert [o['id'] for o in _records(first_run, 'organizations')] == [5, 4]
        # The bookmark has not moved; the resume range covers what was emitted.
        org_state = state['bookmarks']['organizations']
        assert org_state['updated_at'] == '2026-03-01T00:00:00Z'
        assert org_state['resume_newest'] == '2026-03-05T00:00:00.000000Z'
        assert org_state['resume_oldest'] == '2026-03-04T00:00:00.000000Z'

        # Between runs, a new organization arrives at the top.
        records.insert(0, {'id': 6, 'updated_at': '2026-03-06T00:00:00Z'})
        fail['on'] = False
        second_run = list(_instance(Organizations).sync(state))

    # 4 is re-emitted because it sits on the resume boundary; 5 is skipped.
    assert [o['id'] for o in _records(second_run, 'organizations')] == [6, 4, 3, 2]
    assert state['bookmarks']['organizations'] == {'updated_at': '2026-03-06T00:00:00.000000Z'}


def test_tickets_use_the_tickets_list_with_metric_sets(fake_zendesk):
    tickets = [
        {'id': 2, 'updated_at': '2026-03-02T00:00:00Z', 'generated_timestamp': 1772409600, 'fields': []},
        {'id': 1, 'updated_at': '2025-12-01T00:00:00Z', 'generated_timestamp': 1764547200, 'fields': []},
    ]
    fake_zendesk.routes['/api/v2/tickets'] = _pages(
        'tickets', tickets, extra=lambda chunk: {'metric_sets': [{'ticket_id': t['id'], 'id': t['id'] * 10} for t in chunk]})
    tickets_stream = _instance(Tickets)
    metrics = STREAMS['ticket_metrics']
    with patch.object(metrics, 'stream', MagicMock(tap_stream_id='ticket_metrics')):
        state = _state('tickets', 'generated_timestamp', '2026-01-01T00:00:00Z')
        emitted = list(tickets_stream.sync(state))

    assert [t['id'] for t in _records(emitted, 'tickets')] == [2]
    assert _records(emitted, 'ticket_metrics') == [{'ticket_id': 2, 'id': 20}]
    assert fake_zendesk.calls[0][1]['include'] == 'metric_sets'
    assert fake_zendesk.calls[0][1]['sort'] == '-updated_at'
    assert state['bookmarks']['tickets'] == {'generated_timestamp': '2026-03-02T00:00:00.000000Z'}
    _assert_no_blocked_calls(fake_zendesk)


def test_ticket_metric_events_come_from_the_tickets_metric_events_sideload(fake_zendesk):
    tickets = [
        {'id': 2, 'updated_at': '2026-03-02T00:00:00Z'},
        {'id': 1, 'updated_at': '2025-12-01T00:00:00Z'},
    ]
    fake_zendesk.routes['/api/v2/tickets'] = _pages('tickets', tickets)
    fake_zendesk.routes['/api/v2/tickets/2.json'] = lambda params: _response(200, {
        'ticket': {'id': 2},
        'metric_events': {
            'reply_time': [
                {'id': 21, 'ticket_id': 2, 'metric': 'reply_time', 'instance_id': 1,
                 'type': 'activate', 'time': '2026-03-01T10:00:00Z'},
                {'id': 20, 'ticket_id': 2, 'metric': 'reply_time', 'instance_id': 1,
                 'type': 'activate', 'time': '2025-11-01T10:00:00Z'},
            ],
            'agent_work_time': [
                {'id': 22, 'metric': 'agent_work_time', 'instance_id': 1,
                 'type': 'measure', 'time': '2026-03-02T00:00:00Z'},
            ],
        },
    })
    state = _state('ticket_metric_events', 'time', '2026-01-01T00:00:00Z')

    emitted = list(_instance(TicketMetricEvents).sync(state))

    events = _records(emitted, 'ticket_metric_events')
    assert sorted(e['id'] for e in events) == [21, 22]
    assert all(e['ticket_id'] == 2 for e in events)
    ticket_call = [c for c in fake_zendesk.calls if urlparse(c[0]).path == '/api/v2/tickets/2.json']
    assert ticket_call[0][1] == {'include': 'metric_events'}
    assert '/api/v2/tickets/1.json' not in fake_zendesk.paths()
    assert state['bookmarks']['ticket_metric_events'] == {'time': '2026-03-02T00:00:00.000000Z'}
    _assert_no_blocked_calls(fake_zendesk)


def test_user_identities_come_from_the_users_identities_sideload(fake_zendesk):
    fake_zendesk.routes['/api/v2/users'] = _pages('users', USERS, extra=lambda chunk: {
        'identities': [{'id': u['id'] * 100, 'user_id': u['id'], 'type': 'email',
                        'updated_at': u['updated_at']} for u in chunk]})
    state = _state('user_identities', 'updated_at', '2026-03-01T00:00:00Z')

    emitted = list(_instance(UserIdentities).sync(state))

    assert [i['id'] for i in _records(emitted, 'user_identities')] == [300, 200]
    assert fake_zendesk.calls[0][1]['include'] == 'identities'
    assert state['bookmarks']['user_identities'] == {'updated_at': '2026-03-03T00:00:00.000000Z'}
    _assert_no_blocked_calls(fake_zendesk)


def test_articles_use_the_help_center_articles_list(fake_zendesk):
    articles = [
        {'id': 2, 'updated_at': '2026-03-02T00:00:00Z'},
        {'id': 1, 'updated_at': '2025-12-01T00:00:00Z'},
    ]
    fake_zendesk.routes['/api/v2/help_center/articles'] = _pages('articles', articles)
    state = _state('articles', 'updated_at', '2026-01-01T00:00:00Z')

    emitted = list(_instance(Articles).sync(state))

    assert [a['id'] for a in _records(emitted, 'articles')] == [2]
    params = fake_zendesk.calls[0][1]
    assert params['sort_by'] == 'updated_at' and params['sort_order'] == 'desc'
    assert 'start_time' not in params
    _assert_no_blocked_calls(fake_zendesk)


def test_organizations_no_longer_use_zenpy_incremental(fake_zendesk):
    fake_zendesk.routes['/api/v2/organizations'] = _pages('organizations', USERS)
    stream = _instance(Organizations)
    list(stream.sync(_state('organizations', 'updated_at', '2026-03-01T00:00:00Z')))
    stream.client.organizations.incremental.assert_not_called()
    assert fake_zendesk.paths()[0] == '/api/v2/organizations'


@pytest.mark.parametrize('headers,expected', [
    ({'Retry-After': '7'}, 7),
    ({'Retry-After': '2.5'}, 2),
    ({}, http.DEFAULT_RETRY_AFTER_SEC),
    ({'Retry-After': 'soon'}, http.DEFAULT_RETRY_AFTER_SEC),
])
def test_retry_after_is_read_safely(headers, expected):
    assert http.retry_after_seconds(_response(429, {}, headers)) == expected


def test_rate_limited_list_request_waits_and_retries(fake_zendesk):
    serve = _pages('users', USERS)
    attempts = {'n': 0}

    def limited(params):
        attempts['n'] += 1
        if attempts['n'] == 1:
            return _response(429, {}, {'Retry-After': '3'})
        return serve(params)
    fake_zendesk.routes['/api/v2/users'] = limited

    with patch('tap_zendesk.http.sleep') as mock_sleep:
        emitted = list(_instance(Users).sync(_state('users', 'updated_at', '2026-03-01T00:00:00Z')))

    mock_sleep.assert_any_call(3)
    assert [u['id'] for u in _records(emitted, 'users')] == [3, 2]
