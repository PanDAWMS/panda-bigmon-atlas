import logging

from atlas.prodtask.models import ProductionTask, VerifiedTaskConfig, VerifiedTaskConfigScout
from atlas.prodtask.models import HashTag
from atlas.prodtask.helper import form_json_request_dict
from atlas.celerybackend.celery import app
from atlas.prodtask.models import TRequest
from atlas.prodtask.views import set_request_status

_jsonLogger = logging.getLogger('prodtask_ELK')



def fill_verified_from_existing_tasks(task_ids: list[int]):
    for task_id in task_ids:
        task = ProductionTask.objects.get(id=task_id)
        if task.status in [ProductionTask.STATUS.DONE, ProductionTask.STATUS.FINISHED] and 'valid' not in task.name:
            existing_check = VerifiedTaskConfig.get_or_create_verified_task_config(task_id, VerifiedTaskConfig.Status.VERIFIED)
            existing_check.status = VerifiedTaskConfig.Status.VERIFIED
            existing_check.save()

def release_scout_requests(task_id) -> list[int]:
    scout_check = VerifiedTaskConfigScout.objects.get(task_id=task_id).config
    scout_check.status = VerifiedTaskConfig.Status.VERIFIED
    scout_check.save()
    hashtag = HashTag.objects.get(hashtag=VerifiedTaskConfig.ACTIVE_SCOUT_HASHTAG)
    requests_to_release = set()
    for task in scout_check.scout_tasks:
        task.remove_hashtag(hashtag)
        requests_to_release.add(task.request_id)
    return list(requests_to_release)




@app.task()
def check_scout_tasks():
    hashtag = HashTag.objects.get(hashtag=VerifiedTaskConfig.ACTIVE_SCOUT_HASHTAG)
    tasks = hashtag.tasks
    requests_to_release = set()
    requests_to_stop = set()
    for task in tasks:
        if task.status in ProductionTask.BAD_STATUS:
            task.remove_hashtag(hashtag)
            try:
                task.set_hashtag(VerifiedTaskConfig.FAILED_SCOUT_HASHTAG)
            except:
                pass
            requests_to_stop.add(task.request.reqid)
        if task.total_files_finished is not None and task.total_files_finished > 0:
            requests_to_release.update(release_scout_requests(task.id))
    for production_request_id in list(requests_to_release):
        production_request = TRequest.objects.get(reqid=production_request_id)
        _jsonLogger.info(f'Release scouting request',
                         extra=form_json_request_dict(production_request_id, None,
                                                ))
        if production_request.cstatus == TRequest.STATUS.SCOUTING:
            set_request_status('cron', production_request_id, 'approved', 'Scouting done',
                               'Request was approved after scouting')
    for production_request_id in list(requests_to_stop):
        production_request = TRequest.objects.get(reqid=production_request_id)
        if production_request.cstatus == TRequest.STATUS.SCOUTING and not VerifiedTaskConfig.scouting_task_exists(production_request_id):
            set_request_status('cron', production_request_id, TRequest.STATUS.PROBLEMS, 'Scouting failed',
                               'Request was not approved after scouting')
            _jsonLogger.info(f'Scouting failed request',
                             extra=form_json_request_dict(production_request_id, None,
                                                          ))


