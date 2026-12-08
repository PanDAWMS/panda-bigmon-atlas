import json
from decimal import Decimal
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock, PropertyMock, patch

from django.db import models
from django.db.models import Q
from django.db.models.query import ModelIterable
from django.test import SimpleTestCase
from django.test.utils import isolate_apps
from rest_framework.renderers import JSONRenderer
from rest_framework.test import APIRequestFactory, force_authenticate

from atlas.prodtask.models import TRequest
from atlas.prodtask_api.production_requests import production_requests, request_parameter_filter


class ProductionRequestsTests(SimpleTestCase):
    def setUp(self):
        self.factory = APIRequestFactory()
        self.requests_patch = patch('atlas.prodtask_api.production_requests.TRequest')
        self.tasks_patch = patch('atlas.prodtask_api.production_requests.ProductionTask')
        self.statuses_patch = patch('atlas.prodtask_api.production_requests.RequestStatus')
        self.requests = self.requests_patch.start()
        self.tasks = self.tasks_patch.start()
        self.statuses = self.statuses_patch.start()
        self.addCleanup(self.requests_patch.stop)
        self.addCleanup(self.tasks_patch.stop)
        self.addCleanup(self.statuses_patch.stop)
        self.queryset = self.requests.objects.all.return_value
        self.queryset.filter.return_value = self.queryset
        self.queryset.order_by.return_value = self.queryset
        self.queryset.prefetch_related.return_value = self.queryset
        self.queryset.__getitem__.side_effect = lambda index: self.rows[index]
        self.queryset.__len__.side_effect = lambda: len(self.rows)
        self.statuses.objects.filter.return_value.only.return_value.order_by.return_value._iterable_class = ModelIterable
        self.tasks.objects.filter.return_value.order_by.return_value.values.return_value.annotate.return_value = []
        self.set_rows(201)

    def set_rows(self, count):
        self.rows = [
            TRequest(reqid=Decimal(number), ref_link='link', phys_group='PHYS', campaign='mc23',
                 manager='manager', subcampaign='mc23a', project_id='mc23_13p6TeV',
                 request_type='MC', cstatus='working', description='description', provenance='AP',
                 is_error=False, info_fields=None)
            for number in range(count, 0, -1)]
        for production_request in self.rows:
            production_request._prefetched_objects_cache = {'requeststatus_set': []}

    def get(self, params=None, authenticated=True):
        request = self.factory.get('/api/production_requests/', params or {})
        if authenticated:
            force_authenticate(request, user=Mock(is_authenticated=True))
        return production_requests(request)

    def test_pagination_is_fixed_at_200_and_preserves_filters_in_links(self):
        response = self.get({'campaign': 'mc23', 'page_size': 1})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data['count'], 201)
        self.assertEqual(len(response.data['results']), 200)
        self.assertIsNone(response.data['previous'])
        self.assertIn('page=2', response.data['next'])
        self.assertIn('campaign=mc23', response.data['next'])
        self.queryset.order_by.assert_called_with('-reqid')
        response = self.get({'page': 2})
        self.assertEqual(len(response.data['results']), 1)
        self.assertEqual(response.data['results'][0]['reqid'], 1)
        self.assertIsNone(response.data['next'])
        self.assertIsNotNone(response.data['previous'])

    def test_counts_are_grouped_for_only_the_current_page(self):
        self.tasks.objects.filter.return_value.order_by.return_value.values.return_value.annotate.return_value = [
            {'request_id': 201, 'status': 'running', 'count': 5},
            {'request_id': 201, 'status': 'done', 'count': 3},
            {'request_id': 201, 'status': None, 'count': 1}]
        response = self.get()
        row = response.data['results'][0]
        self.assertEqual(row['task_counts'], {'running': 5, 'done': 3, 'unknown': 1})
        self.assertEqual(row['type'], 'MC')
        self.assertEqual(row['status'], 'working')
        self.assertNotIn('open_ended', row)
        self.assertNotIn('request_type', row)
        self.assertEqual(response.data['results'][1]['task_counts'], {})
        self.tasks.objects.filter.assert_called_once_with(request_id__in=list(range(201, 1, -1)))

    def test_filters_use_request_table_semantics_and_exclude_open_ended(self):
        self.get({'phys_group': 'NOVALI', 'status': 'ended', 'type': 'MC',
                  'project': 'mc23_13p6TeV', 'description': 'sample', 'open_ended': 'Open ended'})
        actual = [call.args[0] for call in self.queryset.filter.call_args_list]
        self.assertCountEqual(actual, [~Q(phys_group__iexact='VALI'),
            Q(cstatus__in=['finished', 'cancelled', 'done', 'processed']),
            Q(request_type__icontains='MC'), Q(project_id='mc23_13p6TeV'),
            Q(description__icontains='sample')])

    def test_decimal_request_ids_render_as_json_integers_and_match_task_counts(self):
        self.set_rows(1)
        request_id = Decimal('999999999999')
        self.rows[0].reqid = request_id
        self.tasks.objects.filter.return_value.order_by.return_value.values.return_value.annotate.return_value = [
            {'request_id': request_id, 'status': 'running', 'count': 2}]

        response = self.get()
        result = json.loads(JSONRenderer().render(response.data))['results'][0]
        self.assertIs(type(result['reqid']), int)
        self.assertEqual(result['reqid'], 999999999999)
        self.assertEqual(result['task_counts'], {'running': 2})
        ids = self.tasks.objects.filter.call_args.kwargs['request_id__in']
        self.assertEqual(ids, [999999999999])
        self.assertIs(type(ids[0]), int)

    def test_additional_metadata_and_dates_are_returned_for_the_current_page(self):
        row = self.rows[0]
        row.is_error = True
        row.info_fields = json.dumps({'priority': '-2,900', 'long_description': 'Full request description'})
        row._prefetched_objects_cache['requeststatus_set'] = [
            SimpleNamespace(status='waiting', timestamp=datetime(2026, 12, 1, 10, tzinfo=timezone.utc)),
            SimpleNamespace(status='registered', timestamp=datetime(2026, 12, 2, 12, tzinfo=timezone.utc))]

        response = self.get()
        result = json.loads(JSONRenderer().render(response.data))['results'][0]
        self.assertIs(result['has_slice_error'], True)
        self.assertEqual(result['priority'], '0+,900')
        self.assertEqual(result['long_description'], 'Full request description')
        self.assertEqual(result['created_at'], '2026-12-01')
        self.assertEqual(result['approved_at'], '2026-12-02')
        self.assertNotIn('is_error', result)
        self.assertNotIn('info_fields', result)
        self.statuses.objects.filter.assert_called_once_with(status__in=['waiting', 'registered'])
        self.statuses.objects.filter.return_value.only.return_value.order_by.assert_called_once_with('timestamp', 'id')
        self.queryset.prefetch_related.assert_called_once()

    def test_metadata_uses_the_model_properties(self):
        self.set_rows(1)
        with patch.object(TRequest, 'request_created', new_callable=PropertyMock, return_value='created'), \
                patch.object(TRequest, 'request_approved', new_callable=PropertyMock, return_value='approved'), \
                patch.object(TRequest, 'priority', new_callable=PropertyMock, return_value='priority'), \
                patch.object(TRequest, 'long_description', new_callable=PropertyMock, return_value='description'):
            result = self.get().data['results'][0]
        self.assertEqual(result['created_at'], 'created')
        self.assertEqual(result['approved_at'], 'approved')
        self.assertEqual(result['priority'], 'priority')
        self.assertEqual(result['long_description'], 'description')

    @patch('atlas.prodtask.models.RequestStatus')
    def test_date_properties_keep_the_database_fallback_without_prefetch(self, statuses):
        row = self.rows[0]
        del row._prefetched_objects_cache
        statuses.objects.filter.return_value.values.return_value = [
            {'timestamp': datetime(2026, 12, 1, 10, tzinfo=timezone.utc)}]
        self.assertEqual(row.request_created, '2026-12-01')
        statuses.objects.filter.assert_called_with(request=row.reqid, status='waiting')
        self.assertEqual(row.request_approved, '2026-12-01')
        statuses.objects.filter.assert_called_with(request=row.reqid, status='registered')
        statuses.objects.filter.return_value.values.return_value = []
        self.assertEqual(row.request_created, '')
        self.assertEqual(row.request_approved, '')

    def test_missing_metadata_and_nullable_slice_error(self):
        self.set_rows(1)
        row = self.rows[0]
        row.is_error = None
        for info_fields in [None, '{}']:
            with self.subTest(info_fields=info_fields):
                row.info_fields = info_fields
                result = self.get().data['results'][0]
                self.assertIsNone(result['has_slice_error'])
                for field in ['priority', 'long_description', 'created_at', 'approved_at']:
                    self.assertEqual(result[field], '')

    @isolate_apps()
    def test_none_request_id_matches_no_rows_without_invalid_decimal_conversion(self):
        class RequestIdQueryModel(models.Model):
            reqid = models.DecimalField(primary_key=True, decimal_places=0, max_digits=12)

            class Meta:
                app_label = 'prodtask_api'

        predicate = request_parameter_filter('reqid', 'None')
        # Use a real DecimalField queryset to exercise Django's value preparation.
        queryset = RequestIdQueryModel.objects.filter(predicate)
        self.assertEqual(queryset.count(), 0)
        self.assertFalse(queryset.exists())

        self.set_rows(0)
        response = self.get({'reqid': 'None'})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data['count'], 0)
        self.assertEqual(response.data['results'], [])
        self.queryset.filter.assert_called_once_with(Q(pk__in=[]))
        self.tasks.objects.filter.assert_not_called()

    def test_empty_results_and_invalid_pages(self):
        self.set_rows(0)
        response = self.get()
        self.assertEqual(response.data['results'], [])
        self.assertEqual(response.data['count'], 0)
        self.tasks.objects.filter.assert_not_called()
        for page in ['0', '-1', 'invalid', '2']:
            with self.subTest(page=page):
                self.assertEqual(self.get({'page': page}).status_code, 404)

    def test_status_aliases_and_case_insensitive_exact_filters(self):
        for value, expected in [
            ('active', Q(cstatus__in=['approved', 'monitoring', 'working', 'reworking', 'remonitoring',
                                    'registered', 'waiting', 'hold', 'scouting', 'problems'])),
            ('notest', ~Q(cstatus__iexact='test')),
            ('WORKING', Q(cstatus__iexact='WORKING')),
        ]:
            with self.subTest(status=value):
                self.queryset.filter.reset_mock()
                self.get({'status': value, 'phys_group': 'phys'})
                self.assertCountEqual([call.args[0] for call in self.queryset.filter.call_args_list],
                                      [Q(phys_group__iexact='phys'), expected])

    def test_text_filters_and_empty_string_sentinel(self):
        self.get({'reqid': '123', 'ref_link': 'JIRA', 'campaign': 'MC23', 'manager': 'alice',
                  'subcampaign': 'MC23a', 'description': 'None', 'provenance': 'AP'})
        self.assertCountEqual([call.args[0] for call in self.queryset.filter.call_args_list], [
            Q(reqid__icontains='123'), Q(ref_link__icontains='JIRA'), Q(campaign__icontains='MC23'),
            Q(manager__icontains='alice'), Q(subcampaign__icontains='MC23a'),
            Q(description__exact=''), Q(provenance__icontains='AP')])

    def test_authentication_is_required(self):
        self.assertEqual(self.get(authenticated=False).status_code, 401)
        self.requests.objects.all.assert_not_called()
