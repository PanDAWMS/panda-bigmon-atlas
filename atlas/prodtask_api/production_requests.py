"""Paginated production request metadata and task status counts."""

from django.db.models import Count, Q
from rest_framework.authentication import BasicAuthentication, SessionAuthentication, TokenAuthentication
from rest_framework.decorators import api_view, authentication_classes, permission_classes
from rest_framework.pagination import PageNumberPagination
from rest_framework.permissions import IsAuthenticated

from atlas.prodtask.models import ProductionTask, TRequest


REQUEST_FIELDS = {
    'reqid': 'reqid',
    'ref_link': 'ref_link',
    'phys_group': 'phys_group',
    'campaign': 'campaign',
    'manager': 'manager',
    'subcampaign': 'subcampaign',
    'project': 'project',
    'type': 'request_type',
    'status': 'cstatus',
    'description': 'description',
    'provenance': 'provenance',
}


def request_parameter_filter(name, value):
    """Build API filters while preserving the request table's matching rules."""
    if name == 'phys_group':
        if value == 'NOVALI':
            return ~Q(phys_group__iexact='VALI')
        return Q(phys_group__iexact=value)
    if name == 'project':
        return Q(project_id=value)
    if name == 'status':
        if value == 'notest':
            return ~Q(cstatus__iexact='test')
        if value == 'active':
            return Q(cstatus__in=['approved', 'monitoring', 'working', 'reworking', 'remonitoring',
                                 'registered', 'waiting', 'hold', 'scouting', 'problems'])
        if value == 'ended':
            return Q(cstatus__in=['finished', 'cancelled', 'done', 'processed'])
        return Q(cstatus__iexact=value)
    field = REQUEST_FIELDS[name]
    if value == 'None':
        return Q(**{f'{field}__exact': ''})
    return Q(**{f'{field}__icontains': value})


class ProductionRequestPagination(PageNumberPagination):
    page_size = 200


@api_view(['GET'])
@authentication_classes((TokenAuthentication, BasicAuthentication, SessionAuthentication))
@permission_classes((IsAuthenticated,))
def production_requests(request):
    """Return request parameter fields and task_counts, 200 requests per page.

    Query filters are reqid, ref_link, phys_group, campaign, manager, subcampaign,
    project, type, status, description, and provenance. Results are ordered by
    descending reqid. The response contains count, next, previous, and results;
    task_counts includes only statuses with tasks. Requests without tasks have
    empty task_counts. Tasks without a status are counted as unknown.
    """
    queryset = TRequest.objects.all()
    for name in REQUEST_FIELDS:
        value = request.query_params.get(name)
        if value:
            queryset = queryset.filter(request_parameter_filter(name, value))

    paginator = ProductionRequestPagination()
    page = paginator.paginate_queryset(queryset.order_by('-reqid').values(*REQUEST_FIELDS.values()), request)
    results = []
    requests_by_id = {}
    for row in page:
        result = {name: row[field] for name, field in REQUEST_FIELDS.items()}
        result['task_counts'] = {}
        results.append(result)
        requests_by_id[row['reqid']] = result

    if requests_by_id:
        counts = (ProductionTask.objects.filter(request_id__in=list(requests_by_id))
                  .order_by().values('request_id', 'status').annotate(count=Count('id')))
        for count in counts:
            requests_by_id[count['request_id']]['task_counts'][count['status'] or 'unknown'] = count['count']

    return paginator.get_paginated_response(results)
