import singer
from singer import utils
from tap_zendesk.streams import (
    Stream, CursorBasedStream, RecentlyUpdatedStream, HEADERS,
    DEFAULT_SUBSTREAM_WORKERS, fetch_in_order,
)
from tap_zendesk.sync import CHECKPOINT_SENTINEL
from tap_zendesk import http

LOGGER = singer.get_logger()


class AuditLogs(CursorBasedStream):
    name = "audit_logs"
    replication_method = "INCREMENTAL"
    replication_key = "created_at"
    endpoint = 'https://{}.zendesk.com/api/v2/audit_logs'
    item_key = 'audit_logs'

    def sync(self, state):
        bookmark = self.get_bookmark(state)
        params = {
            'filter[created_at][]': utils.strftime(bookmark),
            'sort': 'created_at',
        }
        logs = self.get_objects(params=params)
        for log in logs:
            if utils.strptime_with_tz(log['created_at']) >= bookmark:
                self.update_bookmark(state, log['created_at'])
                yield (self.stream, log)


class Automations(CursorBasedStream):
    name = "automations"
    replication_method = "FULL_TABLE"
    endpoint = 'https://{}.zendesk.com/api/v2/automations'
    item_key = 'automations'

    def sync(self, state):
        automations = self.get_objects()
        for automation in automations:
            yield (self.stream, automation)


class Brands(CursorBasedStream):
    name = "brands"
    replication_method = "FULL_TABLE"
    endpoint = 'https://{}.zendesk.com/api/v2/brands'
    item_key = 'brands'

    def sync(self, state):
        brands = self.get_objects()
        for brand in brands:
            yield (self.stream, brand)


class CustomRoles(Stream):
    name = "custom_roles"
    replication_method = "INCREMENTAL"
    replication_key = "updated_at"
    endpoint = 'https://{}.zendesk.com/api/v2/custom_roles'
    item_key = 'custom_roles'

    def get_objects(self):
        url = self.endpoint.format(self.config['subdomain'])
        pages = http.get_offset_based(url, self.config['access_token'], self.request_timeout)
        for page in pages:
            yield from page.get(self.item_key, [])

    def sync(self, state):
        bookmark = self.get_bookmark(state)
        roles = self.get_objects()
        for role in roles:
            if utils.strptime_with_tz(role['updated_at']) >= bookmark:
                self.update_bookmark(state, role['updated_at'])
                yield (self.stream, role)


class DeletedTickets(Stream):
    name = "deleted_tickets"
    replication_method = "FULL_TABLE"
    endpoint = 'https://{}.zendesk.com/api/v2/deleted_tickets'
    item_key = 'deleted_tickets'

    def get_objects(self):
        url = self.endpoint.format(self.config['subdomain'])
        pages = http.get_offset_based(url, self.config['access_token'], self.request_timeout)
        for page in pages:
            yield from page.get(self.item_key, [])

    def sync(self, state):
        for ticket in self.get_objects():
            yield (self.stream, ticket)

    def check_access(self):
        url = self.endpoint.format(self.config['subdomain'])
        HEADERS['Authorization'] = 'Bearer {}'.format(self.config['access_token'])
        try:
            http.call_api(url, self.request_timeout, params={'per_page': 1}, headers=HEADERS)
        except http.ZendeskForbiddenError:
            LOGGER.warning("No access to deleted_tickets — user may lack view_deleted_tickets permission")
            raise
        except http.ZendeskNotFoundError:
            pass


class OrganizationFields(CursorBasedStream):
    name = "organization_fields"
    replication_method = "INCREMENTAL"
    replication_key = "updated_at"
    endpoint = 'https://{}.zendesk.com/api/v2/organization_fields'
    item_key = 'organization_fields'

    def sync(self, state):
        bookmark = self.get_bookmark(state)
        fields = self.get_objects()
        for field in fields:
            if utils.strptime_with_tz(field['updated_at']) >= bookmark:
                self.update_bookmark(state, field['updated_at'])
                yield (self.stream, field)


class OrganizationMemberships(CursorBasedStream):
    name = "organization_memberships"
    replication_method = "INCREMENTAL"
    replication_key = "updated_at"
    endpoint = 'https://{}.zendesk.com/api/v2/organization_memberships'
    item_key = 'organization_memberships'

    def sync(self, state):
        bookmark = self.get_bookmark(state)
        memberships = self.get_objects()
        for membership in memberships:
            if utils.strptime_with_tz(membership['updated_at']) >= bookmark:
                self.update_bookmark(state, membership['updated_at'])
                yield (self.stream, membership)


class Schedules(Stream):
    name = "schedules"
    replication_method = "INCREMENTAL"
    replication_key = "updated_at"
    endpoint = 'https://{}.zendesk.com/api/v2/business_hours/schedules.json'
    item_key = 'schedules'

    def get_objects(self):
        url = self.endpoint.format(self.config['subdomain'])
        pages = http.get_offset_based(url, self.config['access_token'], self.request_timeout)
        for page in pages:
            yield from page.get(self.item_key, [])

    def sync(self, state):
        bookmark = self.get_bookmark(state)
        schedules = self.get_objects()
        for schedule in schedules:
            if utils.strptime_with_tz(schedule['updated_at']) >= bookmark:
                self.update_bookmark(state, schedule['updated_at'])
                yield (self.stream, schedule)


class TicketActivities(CursorBasedStream):
    name = "ticket_activities"
    replication_method = "INCREMENTAL"
    replication_key = "updated_at"
    endpoint = 'https://{}.zendesk.com/api/v2/activities'
    item_key = 'activities'

    def sync(self, state):
        bookmark = self.get_bookmark(state)
        params = {'sort_by': 'created_at', 'sort_order': 'asc'}
        activities = self.get_objects(params=params)
        for activity in activities:
            if utils.strptime_with_tz(activity['updated_at']) >= bookmark:
                self.update_bookmark(state, activity['updated_at'])
                yield (self.stream, activity)


class TicketMetricEvents(RecentlyUpdatedStream):
    """
    Metric events for each ticket updated since the bookmark.

    Zendesk replaced the incremental ticket_metric_events export with the
    `metric_events` sideload on the Tickets API. Zendesk documents that
    sideload for a single ticket, so the stream lists changed tickets and
    reads each one with include=metric_events.
    """
    name = "ticket_metric_events"
    replication_method = "INCREMENTAL"
    replication_key = "time"
    item_key = "tickets"
    endpoint = "https://{}.zendesk.com/api/v2/tickets"
    ticket_endpoint = "https://{}.zendesk.com/api/v2/tickets/{}.json"

    def __init__(self, client=None, config=None):
        super().__init__(client, config)
        self._warned_missing_sideload = False

    def fetch_events(self, ticket_id):
        """HTTP-only; threadsafe."""
        url = self.ticket_endpoint.format(self.config['subdomain'], ticket_id)
        headers = {
            'Content-Type': 'application/json',
            'Accept': 'application/json',
            'Authorization': 'Bearer {}'.format(self.config['access_token']),
        }
        try:
            response = http.call_api(url, self.request_timeout, params={'include': 'metric_events'}, headers=headers)
        except http.ZendeskNotFoundError:
            LOGGER.warning("Unable to retrieve metric events for ticket (ID: %s), record not found", ticket_id)
            return []
        body = response.json()
        if 'metric_events' not in body:
            if not self._warned_missing_sideload:
                self._warned_missing_sideload = True
                LOGGER.warning("ticket_metric_events: Zendesk returned no metric_events sideload for ticket %s",
                               ticket_id)
            return []
        sideload = body.get('metric_events') or {}
        # The sideload groups events by metric name; accept a flat list too.
        groups = sideload.values() if isinstance(sideload, dict) else [sideload]
        events = []
        for group in groups:
            for event in group or []:
                event.setdefault('ticket_id', ticket_id)
                events.append(event)
        return events

    def sync(self, state):
        bookmark = self.get_bookmark(state)
        workers = max(1, int(self.config.get('substream_workers') or DEFAULT_SUBSTREAM_WORKERS))
        changed_tickets = (ticket for ticket, _ in self.changed_records(state))
        for ticket, events in fetch_in_order(changed_tickets, lambda t: self.fetch_events(t['id']), workers):
            for event in events:
                if event.get('time') and utils.strptime_with_tz(event['time']) < bookmark:
                    continue
                yield (self.stream, event)
            self.mark_done(state, ticket)
            yield (CHECKPOINT_SENTINEL, None)
        self.finish(state)


class TicketSkips(CursorBasedStream):
    name = "ticket_skips"
    replication_method = "INCREMENTAL"
    replication_key = "updated_at"
    endpoint = 'https://{}.zendesk.com/api/v2/skips.json'
    item_key = 'skips'

    def sync(self, state):
        bookmark = self.get_bookmark(state)
        skips = self.get_objects()
        for skip in skips:
            if utils.strptime_with_tz(skip['updated_at']) >= bookmark:
                self.update_bookmark(state, skip['updated_at'])
                yield (self.stream, skip)


class Triggers(CursorBasedStream):
    name = "triggers"
    replication_method = "INCREMENTAL"
    replication_key = "updated_at"
    endpoint = 'https://{}.zendesk.com/api/v2/triggers'
    item_key = 'triggers'

    def sync(self, state):
        bookmark = self.get_bookmark(state)
        triggers = self.get_objects()
        for trigger in triggers:
            if utils.strptime_with_tz(trigger['updated_at']) >= bookmark:
                self.update_bookmark(state, trigger['updated_at'])
                yield (self.stream, trigger)


class UserFields(CursorBasedStream):
    name = "user_fields"
    replication_method = "FULL_TABLE"
    endpoint = 'https://{}.zendesk.com/api/v2/user_fields'
    item_key = 'user_fields'

    def sync(self, state):
        fields = self.get_objects()
        for field in fields:
            yield (self.stream, field)


class UserIdentities(RecentlyUpdatedStream):
    """Identities of each user updated since the bookmark, from the List Users identities sideload."""
    name = "user_identities"
    replication_method = "INCREMENTAL"
    replication_key = "updated_at"
    item_key = "users"
    endpoint = "https://{}.zendesk.com/api/v2/users"
    list_params = {'include': 'identities'}

    def sync(self, state):
        identities_by_user = {}
        current_page = None
        for user, page in self.changed_records(state):
            if page is not current_page:
                current_page = page
                identities_by_user = {}
                for identity in page.get('identities') or []:
                    identities_by_user.setdefault(identity.get('user_id'), []).append(identity)
            for identity in identities_by_user.get(user.get('id'), []):
                yield (self.stream, identity)
            self.mark_done(state, user)
            yield (CHECKPOINT_SENTINEL, None)
        self.finish(state)
