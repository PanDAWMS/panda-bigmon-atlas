from unittest.mock import Mock, patch

from django.db.models import Q
from django.test import SimpleTestCase
from rest_framework.test import APIRequestFactory, force_authenticate

from atlas.prodtask_api.production_requests import production_requests


class ProductionRequestsTests(SimpleTestCase):
    def setUp(self):
        self.factory = APIRequestFactory()
        self.requests_patch = patch('atlas.prodtask_api.production_requests.TRequest')
        self.tasks_patch = patch('atlas.prodtask_api.production_requests.ProductionTask')
        self.requests = self.requests_patch.start()
        self.tasks = self.tasks_patch.start()
        self.addCleanup(self.requests_patch.stop)
        self.addCleanup(self.tasks_patch.stop)
        self.queryset = self.requests.objects.all.return_value
        self.queryset.filter.return_value = self.queryset
        self.queryset.order_by.return_value = self.queryset
        self.tasks.objects.filter.return_value.order_by.return_value.values.return_value.annotate.return_value = []
        self.set_rows(201)

    def set_rows(self, count):
        self.queryset.values.return_value = [
            dict(reqid=number, ref_link='link', phys_group='PHYS', campaign='mc23',
                 manager='manager', subcampaign='mc23a', project='mc23_13p6TeV',
                 request_type='MC', cstatus='working', description='description', provenance='AP')
            for number in range(count, 0, -1)]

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
