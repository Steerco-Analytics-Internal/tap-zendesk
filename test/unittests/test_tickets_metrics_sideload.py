from unittest.mock import patch, MagicMock
from tap_zendesk.streams import Tickets


def _selected(stream_id):
    s = MagicMock()
    s.tap_stream_id = stream_id
    return s


@patch('tap_zendesk.streams.http.get_cursor_based')
def test_tickets_get_objects_sideloads_metric_sets(mock_get_cursor_based):
    """List Tickets returns metric sets as one top-level array per page; each is matched to its ticket."""
    mock_get_cursor_based.return_value = iter([{
        'tickets': [
            {'id': 1, 'updated_at': '2026-02-02T00:00:00Z', 'generated_timestamp': 1769990400},
            {'id': 2, 'updated_at': '2026-02-01T00:00:00Z'},
        ],
        'metric_sets': [{'ticket_id': 2, 'id': 22}, {'ticket_id': 1, 'id': 11}],
        'meta': {'has_more': False},
    }])
    stream = Tickets(client=None, config={'subdomain': 'acme', 'access_token': 'tok', 'start_date': '2026-01-01T00:00:00Z'})
    state = {'bookmarks': {'tickets': {'generated_timestamp': '2026-01-01T00:00:00Z'}}}

    tickets = list(stream.get_objects(state))

    sent = mock_get_cursor_based.call_args.kwargs['params']
    assert sent['include'] == 'metric_sets'
    assert sent['sort'] == '-updated_at'
    assert mock_get_cursor_based.call_args.args[0] == 'https://acme.zendesk.com/api/v2/tickets'
    assert [t['metric_set']['id'] for t in tickets] == [11, 22]
    # generated_timestamp stays on every record; filled from updated_at when Zendesk leaves it out.
    assert tickets[0]['generated_timestamp'] == 1769990400
    assert tickets[1]['generated_timestamp'] == 1769904000


@patch('tap_zendesk.streams.TicketComments')
@patch('tap_zendesk.streams.TicketAudits')
@patch('tap_zendesk.streams.TicketMetrics')
def test_tickets_sync_emits_sideloaded_metric_set_and_skips_metrics_endpoint(
    MockMetrics, MockAudits, MockComments,
):
    metrics_inst = MockMetrics.return_value
    metrics_inst.is_selected.return_value = True
    metrics_inst.stream = _selected('ticket_metrics')
    metrics_inst.count = 0

    audits_inst = MockAudits.return_value
    audits_inst.is_selected.return_value = False
    comments_inst = MockComments.return_value
    comments_inst.is_selected.return_value = False

    config = {'subdomain': 'acme', 'access_token': 'tok', 'start_date': '2026-01-01T00:00:00Z'}
    tickets = Tickets(client=None, config=config)
    tickets.stream = _selected('tickets')
    tickets.get_objects = MagicMock(return_value=iter([
        {'id': 1, 'generated_timestamp': 1700000000, 'fields': [], 'metric_set': {'id': 11, 'replies': 2}},
        {'id': 2, 'generated_timestamp': 1700000100, 'fields': [], 'metric_set': {'id': 22, 'replies': 5}},
    ]))
    tickets.get_bookmark = MagicMock(return_value=MagicMock())
    tickets.update_bookmark = MagicMock()

    emitted = list(tickets.sync({}))

    metrics_inst.get_objects.assert_not_called()

    metric_records = [r for s, r in emitted if s is metrics_inst.stream]
    assert metric_records == [
        {'id': 11, 'replies': 2},
        {'id': 22, 'replies': 5},
    ]


@patch('tap_zendesk.streams.TicketComments')
@patch('tap_zendesk.streams.TicketAudits')
@patch('tap_zendesk.streams.TicketMetrics')
def test_tickets_sync_does_not_emit_metrics_when_stream_unselected(
    MockMetrics, MockAudits, MockComments,
):
    metrics_inst = MockMetrics.return_value
    metrics_inst.is_selected.return_value = False
    metrics_inst.stream = _selected('ticket_metrics')
    audits_inst = MockAudits.return_value
    audits_inst.is_selected.return_value = False
    comments_inst = MockComments.return_value
    comments_inst.is_selected.return_value = False

    config = {'subdomain': 'acme', 'access_token': 'tok', 'start_date': '2026-01-01T00:00:00Z'}
    tickets = Tickets(client=None, config=config)
    tickets.stream = _selected('tickets')
    tickets.get_objects = MagicMock(return_value=iter([
        {'id': 1, 'generated_timestamp': 1700000000, 'fields': [], 'metric_set': {'id': 11}},
    ]))
    tickets.get_bookmark = MagicMock(return_value=MagicMock())
    tickets.update_bookmark = MagicMock()

    emitted = list(tickets.sync({}))

    record_streams = [s for s, _ in emitted]
    assert metrics_inst.stream not in record_streams
