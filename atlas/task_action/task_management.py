import json
import re
import time
from abc import ABC, abstractmethod
from enum import Enum
from typing import Optional, List, Dict, Any

from atlas.authorization.resources import can_access, can_task, can_rule, task_facts, task_parameter_candidates
from atlas.authorization.principals import delegated_task_user_rights, group_codes, user_for_username

from celery.result import AsyncResult
from django.contrib.auth.models import User
from django.core.cache import cache
from rest_framework.request import Request
from time import sleep
from atlas.JIRA.client import JIRAClient
from atlas.celerybackend.celery import ProdSysTask, app
from atlas.jediinterface.client import JEDIClient, JEDITaskActionInterface, JEDIClientTest
import logging
from django.utils import timezone

from atlas.prodtask.ddm_api import DDM
from atlas.prodtask.models import ProductionTask, TRequest, ActionStaging, StepAction, JediTasks, TTask, HashTag, \
    DatasetStaging, PandaDatasetStaging, DistributedLock, TemplateVariable, DatasetRecovery, add_or_get_request_hashtag, \
    PostProductionActions
from atlas.prodtask.task_views import sync_deft_jedi_task, create_user_task
from rest_framework.decorators import api_view, authentication_classes, permission_classes
from rest_framework.response import Response
from rest_framework.authentication import TokenAuthentication, BasicAuthentication, SessionAuthentication
from rest_framework.permissions import IsAuthenticated
from rest_framework import status


logger = logging.getLogger('prodtaskwebui')
_jsonLogger = logging.getLogger('prodtask_ELK')
from dataclasses import dataclass, asdict
import urllib3


@dataclass
class FileRecoveryParameters:
    dry_run: bool
    reproduce_parent: bool
    no_child_retry: bool
    resurrect_datasets: bool
    log_file: str
    submitted: str


def file_recovery_async_task_key(dataset: str) -> str:
    return f"FILE_RECOVERY_LOG_{dataset}"

@dataclass
class FileRecoveryCache:
    async_task_id: str
    dataset: str
    parameters: FileRecoveryParameters

    @property
    def cache_key(self) -> str:
        return file_recovery_async_task_key(self.dataset)


class DEFTAction(ABC):

    @abstractmethod
    def create_disable_idds_action(self, task_id):
        pass

    @abstractmethod
    def create_finish_reload_action(self, task_id):
        pass

    # @abstractmethod
    # def increase_task_priority(self, task_id, delta):
    #     pass
    #
    # @abstractmethod
    # def decrease_task_priority(self, task_id, delta):
    #     pass

    @abstractmethod
    def obsolete_task(self, task_id):
        pass

    @abstractmethod
    def obsolete_task_output(self, task_id, output_format):
        pass


    @abstractmethod
    def sync_jedi(self, task_id):
        pass

    @abstractmethod
    def set_hashtag(self, task_id, hashtag_name):
        pass

    @abstractmethod
    def remove_hashtag(self, task_id, hashtag_name):
        pass

    @abstractmethod
    def retry_new(self, task_id):
        pass

    @abstractmethod
    def clean_task_carriages(self, task_id, output_formats):
        pass

    @abstractmethod
    def kill_jobs_in_task(self, task_id, jobs_id_str, code, keepUnmerged):
        pass

    @abstractmethod
    def set_jobs_debug(self, task_id, job_id):
        pass


def clear_input_container(jediTaskID):
    task = JediTasks.objects.get(id=jediTaskID)
    ddm = DDM()
    if task.prodsourcelabel == 'user':
        jedi_task = TTask.objects.get(id=jediTaskID)
        try:
            if TemplateVariable.KEY_NAMES.INPUT_DS in jedi_task.jedi_task_parameters:
                input_container = jedi_task.jedi_task_parameters[TemplateVariable.KEY_NAMES.INPUT_DS]
                if ddm.dataset_exists(input_container) and ddm.is_dsn_container(input_container):
                    input_datasets = ddm.dataset_in_container(input_container)
                    for dataset in input_datasets:
                        if  DatasetRecovery.objects.filter(original_dataset=dataset,status=DatasetRecovery.STATUS.DONE).exists() or DatasetRecovery.objects.filter(original_dataset=dataset.split(':')[-1],status=DatasetRecovery.STATUS.DONE).exists():
                            ddm.delete_datasets_from_container(input_container, [dataset])
        except:
            return None
    return None


@dataclass
class TaskActionExecutor(JEDITaskActionInterface, DEFTAction):
    class ActionType(str, Enum):
        TASK = 'TASK'
        DATASET = 'DATASET'
        GENERAL = 'GENERAL'

    username: str
    comment: str

    #ES_PATTERN = "https://es-atlas.cern.ch/kibana/app/discover#/?_g=(filters:!(),refreshInterval:(pause:!t,value:0),time:(from:now-7d,to:now))&_a=(columns:!(task,action,params,prod_request,user,return_code,return_message),filters:!(('$state':(store:appState),meta:(alias:!n,disabled:!f,index:bce7ecb0-7533-11eb-ba28-77fe4323ac05,key:funcName,negate:!f,params:(query:_log_production_task_action_message),type:phrase),query:(match_phrase:(funcName:_log_production_task_action_message))),('$state':(store:appState),meta:(alias:!n,disabled:!f,index:bce7ecb0-7533-11eb-ba28-77fe4323ac05,key:prod_request,negate:!f,params:(query:{0}),type:phrase),query:(match_phrase:(prod_request:{0})))),index:bce7ecb0-7533-11eb-ba28-77fe4323ac05,interval:M,query:(language:kuery,query:''),sort:!(!('@timestamp',desc)))"
    ES_PATTERN = "https://os-atlas.cern.ch/dashboards/app/data-explorer/discover/#?_a=(discover:(columns:!(task,action,params,prod_request,user,return_code,return_message,_source),interval:M,sort:!(!('@timestamp',desc))),metadata:(indexPattern:bce7ecb0-7533-11eb-ba28-77fe4323ac05,view:discover))&_q=(filters:!(('$state':(store:appState),meta:(alias:!n,disabled:!f,index:bce7ecb0-7533-11eb-ba28-77fe4323ac05,key:funcName,negate:!f,params:(query:_log_production_task_action_message),type:phrase),query:(match_phrase:(funcName:_log_production_task_action_message))),('$state':(store:appState),meta:(alias:!n,disabled:!f,index:bce7ecb0-7533-11eb-ba28-77fe4323ac05,key:prod_request,negate:!f,params:(query:{0}),type:phrase),query:(match_phrase:(prod_request:{0})))),query:(language:kuery,query:''))&_g=(filters:!(),refreshInterval:(pause:!t,value:0),time:(from:now-7d,to:now))"
    JIRA_MESSAGE_TEMPLATE = "Tasks actions for this request can be found [os-atlas|{link}]"
    HT_ANALYSIS_RELOAD = 'analysis_auto_reload'


    def __init__(self, username, comment='', jedi_client=JEDIClient()):
        self.jedi_client = jedi_client
        self.username = username
        self.jira_client = None
        self.comment = comment

    @staticmethod
    def _log_production_task_action_message(username, comment, production_request_id, task_id, action, return_code, return_message, *args):
        _jsonLogger.info("Production task action",
                         extra={'task': str(task_id), 'prod_request': production_request_id,'user': username, 'action': action, 'params': json.dumps(args),
                                'return_code': str(return_code),'return_message': return_message ,'comment': comment})


    def _log_analysis_task_action_message(self, task_id, action, return_code, return_message, *args):
        _jsonLogger.info("Analysis task action",
                         extra={'task': str(task_id), 'user': self.username, 'comment': self.comment,
                                'action': action, 'params': json.dumps(args),
                                'return_code': str(return_code), 'return_message': return_message})


    def _log_rule_action_message(self, dataset, action, return_code, return_message, *args):
        _jsonLogger.info("Rule action",
                         extra={'dataset': str(dataset), 'user': self.username, 'comment': self.comment,
                                'action': action, 'params': json.dumps(args),
                                'return_code': str(return_code), 'return_message': return_message})

    def _log_general_action_message(self, action, return_code, return_message, *args):
        _jsonLogger.info("General action",
                         extra={'user': self.username, 'comment': self.comment,
                                'action': action, 'params': json.dumps(args),
                                'return_code': str(return_code), 'return_message': return_message})

    def _log_action_message(self, task_id, action, return_code, return_message, *args):
        try:

            if ProductionTask.objects.filter(id=task_id).exists():
                task = ProductionTask.objects.get(id=task_id)
                if task.request_id > 300:
                    production_request = task.request
                    es_link = self.ES_PATTERN.format(production_request.reqid)
                    jira_message = self.JIRA_MESSAGE_TEMPLATE.format(link=es_link)
                    if production_request.jira_reference and not production_request.info_field('task_jira_es'):
                        if not self.jira_client:
                            self.jira_client = JIRAClient()
                            self.jira_client.authorize()
                        self.jira_client.add_issue_comment(production_request.jira_reference, jira_message)
                        production_request.set_info_field('task_jira_es', True)
                        production_request.save()
                    self._log_production_task_action_message(self.username, self.comment, production_request.reqid, task_id, action, return_code, return_message, *args)
                    return
            self._log_analysis_task_action_message(task_id, action, return_code, return_message, *args)
        except Exception as ex:
            logger.error(f"Action logging problem: {ex}")
            print(f"Action logging problem: {ex}")


    def _jedi_new_api_decorator(func):
        def inner(self, task_id, *args, **kwargs):
            try:
                result = func(self, task_id, *args, **kwargs)
                logger.info(f"JEDI action {task_id} {func.__name__} with parameters {args} from {self.username} result  {result}")
                return_code = result['success']
                return_message = f'{result["message"]}'
                self._log_action_message(task_id, func.__name__, bool(return_code), return_message, *args)
                return bool(return_code), return_message
            except Exception as ex:
                self._log_action_message(task_id, func.__name__, False, str(ex), *args)
                return False, str(ex)
        return inner

    def _jedi_rule_decorator(func):
        def inner(self, dataset, *args, **kwargs):
            try:
                result = func(self, dataset, *args, **kwargs)
                logger.info(f"JEDI rule action {dataset} {func.__name__} with parameters {args} from {self.username} result  {result}")
                return_code = result['success']
                return_message = f'{result["message"]}'
                self._log_rule_action_message(dataset, func.__name__, bool(return_code), return_message, *args)
                async_action_id = result.get('async_action_id', None)
                return bool(return_code), return_message, async_action_id
            except Exception as ex:
                self._log_rule_action_message(dataset, func.__name__, False, str(ex), *args)
                return False, str(ex), None
        return inner

    def _jedi_decorator(func):
        def inner(self, task_id, *args, **kwargs):
            try:
                result = func(self, task_id, *args, **kwargs)
                logger.info(f"JEDI action {task_id} {func.__name__} with parameters {args} from {self.username} result  {result}")
                return_code, return_message = result
                if type(return_code) is int and return_code == 0:
                    return_code = True
                self._log_action_message(task_id, func.__name__, bool(return_code), return_message, *args)
                return bool(return_code), return_message
            except Exception as ex:
                self._log_action_message(task_id, func.__name__, False, str(ex), *args)
                return False, str(ex)
        return inner

    def _rule_action_logger(func):
        def inner(self, dataset, *args, **kwargs):
            try:
                return_code, return_message = func(self, dataset, *args, **kwargs)
                self._log_rule_action_message(dataset, func.__name__, return_code, return_message, *args)
                return return_code, return_message
            except Exception as ex:
                self._log_rule_action_message(dataset, func.__name__, False, str(ex), *args)
                return False, str(ex)
        return inner

    def _action_logger(func):
        def inner(self, task_id, *args, **kwargs):
            try:
                return_code, return_message = func(self, task_id, *args, **kwargs)
                self._log_action_message(task_id, func.__name__, return_code, return_message, *args)
                return return_code, return_message
            except Exception as ex:
                self._log_action_message(task_id, func.__name__, False, str(ex), *args)
                return False, str(ex)
        return inner

    _jedi_decorator = staticmethod(_jedi_decorator)
    _action_logger = staticmethod(_action_logger)
    _jedi_new_api_decorator = staticmethod(_jedi_new_api_decorator)
    _jedi_rule_decorator = staticmethod(_jedi_rule_decorator)
    _rule_action_logger = staticmethod(_rule_action_logger)

    def obsolete_or_abort_synced_task(self, task_id):
        sync_deft_jedi_task(task_id)
        task = ProductionTask.objects.get(id=task_id)
        if task.status in [ProductionTask.STATUS.DONE, ProductionTask.STATUS.FINISHED]:
            return self.obsolete_task(int(task.id))
        elif task.status not in ProductionTask.NOT_RUNNING:
            return self.killTask(int(task.id))

    @_jedi_new_api_decorator
    def changeTaskPriority(self, jediTaskID, newPriority, *, as_analysis_user: bool = False):
        if not as_analysis_user:
            as_analysis_user = TaskManagementAuthorisation().get_task_info(jediTaskID).is_analy
        return self.jedi_client.changeTaskPriority(jediTaskID, newPriority, as_analysis_user=as_analysis_user)

    def submit_sleep_echo_request(self, jediTaskID, service_name, message: str="prodsys test", seconds=20):
        return self.jedi_client.submit_sleep_echo_request(str(jediTaskID), service_name, message, seconds)

    def get_result(self, request_id: str) -> Dict[str, Any]:
        return self.jedi_client.get_result(request_id)

    @_jedi_new_api_decorator
    def killTask(self, jediTaskID):
        result = self.jedi_client.killTask(jediTaskID)
        if 'success' in result and result['success']:
            try:
                task = ProductionTask.objects.get(id=jediTaskID)
                task.status = ProductionTask.STATUS.TOABORT
                task.save()
            except:
                pass
        return result

    @_jedi_new_api_decorator
    def finishTask(self, jediTaskID, soft=False):
        return self.jedi_client.finishTask(jediTaskID, soft)

    @_jedi_new_api_decorator
    def changeTaskRamCount(self, jediTaskID, ramCount):
        return self.jedi_client.changeTaskRamCount(jediTaskID, ramCount)

    @_jedi_new_api_decorator
    def reassignTaskToSite(self, jediTaskID, site, mode=None):
        return self.jedi_client.reassignTaskToSite(jediTaskID, site, mode)

    @_jedi_new_api_decorator
    def reassignTaskToCloud(self, jediTaskID, cloud, mode=None):
        return  self.jedi_client.reassignTaskToCloud(jediTaskID, cloud, mode)

    @_jedi_new_api_decorator
    def reassignTaskToNucleus(self, jediTaskID, nucleus, mode=None):
        return self.jedi_client.reassignTaskToNucleus( jediTaskID, nucleus, mode)


    @_jedi_new_api_decorator
    def changeTaskWalltime(self, jediTaskID, wallTime):
        return  self.jedi_client.changeTaskWalltime(jediTaskID, wallTime)

    @_jedi_new_api_decorator
    def changeTaskCputime(self, jediTaskID, cpuTime):
        return self.jedi_client.changeTaskCputime(jediTaskID, cpuTime)

    @_jedi_new_api_decorator
    def changeTaskSplitRule(self, jediTaskID, ruleName, ruleValue):
        return self.jedi_client.changeTaskSplitRule(jediTaskID, ruleName, ruleValue)

    @_jedi_new_api_decorator
    def changeTaskAttribute(self, jediTaskID, attrName, attrValue):
        return self.jedi_client.changeTaskAttribute(jediTaskID, attrName, attrValue)

    @_jedi_new_api_decorator
    def retryTask(self, jedi_task_id, new_parameters: dict = None, no_child_retry=False, discard_events=False,
                  disable_staging_mode=False, keep_gshare_priority=False, ignore_hard_exhausted=False):
        if ProductionTask.objects.filter(id=jedi_task_id).exists():
            ddm = DDM()
            task = ProductionTask.objects.get(id=jedi_task_id)
            if task.request_id > 1000:
                if task.input_dataset and not ddm.dataset_exists(task.input_dataset):
                    return {'success': False, 'message':'Command rejected: Input dataset does not exist'}
                for dataset in task.output_non_log_datasets():
                    if not ddm.dataset_exists(dataset):
                        return {'success': False, 'message': f'Command rejected: Output {dataset} dataset does not exist'}

        result = self.jedi_client.retryTask(jedi_task_id, new_parameters, no_child_retry, discard_events, disable_staging_mode, keep_gshare_priority, ignore_hard_exhausted)
        try:
            if 'data' in result and result['data'] == 0:
                task = ProductionTask.objects.get(id=jedi_task_id)
                if task.status in ProductionTask.NOT_RUNNING:
                    task.status = ProductionTask.STATUS.TORETRY
                    pp_action, _ = PostProductionActions.objects.get_or_create(id=ProductionTask.objects.get(id=task.id))
                    pp_action.add_action(PostProductionActions.ACTIONS.SAMPLE_CONTAINER)
                    task.save()
        except:
            pass
        return result

    @_jedi_new_api_decorator
    def enable_job_cloning(self, jedi_task_id: int, mode: Optional[str] = None, multiplicity: Optional[int] = None, num_sites: Optional[int] = None):
        return self.jedi_client.enable_job_cloning(jedi_task_id, mode, multiplicity, num_sites)

    @_jedi_new_api_decorator
    def reloadInput(self, jediTaskID, ignore_hard_exhausted=False):
        clear_input_container(jediTaskID)
        return self.jedi_client.reloadInput(jediTaskID, ignore_hard_exhausted)

    @_jedi_new_api_decorator
    def pauseTask(self, jediTaskID):
        return self.jedi_client.pauseTask(jediTaskID)

    @_jedi_new_api_decorator
    def resumeTask(self, jediTaskID):
        return self.jedi_client.resumeTask(jediTaskID)

    @_jedi_new_api_decorator
    def release_task(self, jediTaskID):
        return self.jedi_client.release_task(jediTaskID)

    @_jedi_new_api_decorator
    def reassignShare(self, jediTaskID, share, reassign_running=False):
        return self.jedi_client.reassignShare([jediTaskID, ], share, reassign_running)

    @_jedi_new_api_decorator
    def triggerTaskBrokerage(self, jediTaskID):
        return self.jedi_client.triggerTaskBrokerage(jediTaskID)

    @_jedi_new_api_decorator
    def avalancheTask(self, jediTaskID):
        return self.jedi_client.avalancheTask(jediTaskID)

    @_jedi_new_api_decorator
    def increaseAttemptNr(self, jediTaskID, increase):
        return self.jedi_client.increaseAttemptNr(jediTaskID, increase)

    @_jedi_new_api_decorator
    def killUnfinishedJobs(self, jediTaskID, code=None, useMailAsID=False):
        return self.jedi_client.killUnfinishedJobs(jediTaskID, code, useMailAsID)

    @_jedi_rule_decorator
    def upload_file_recovery_request(self, dataset,  dry_run=True, reproduce_parent=False, resurrect_datasets=False ):
        cache_key = file_recovery_async_task_key(dataset)
        if cache.get(cache_key):
            try:
                current_result = cache.get(cache_key)
                if current_result['async_task_id']:
                    async_task = AsyncResult(current_result['async_task_id'])
                    if async_task.state in ['PENDING', 'STARTED', 'PROGRESS']:
                        return {'success': False, 'message': f'File recovery for dataset {dataset} is already in progress',
                                'async_action_id': current_result['async_task_id']}
            except:
                pass
        no_child_retry = True
        result = self.jedi_client.upload_file_recovery_request(dataset=dataset, dry_run=dry_run,
                                                               no_child_retry=no_child_retry, reproduce_parent=reproduce_parent,
                                                               resurrect_datasets=resurrect_datasets)
        if 'data' in result and 'logFileURL' in result['data']:
            try:
                async_task = read_jedi_log.delay(result['data']['logFileURL'])
                cache_data = FileRecoveryCache(
                    async_task_id=async_task.id,
                    dataset=dataset,
                    parameters=FileRecoveryParameters(
                        dry_run=dry_run,
                        reproduce_parent=reproduce_parent,
                        no_child_retry=no_child_retry,
                        resurrect_datasets=resurrect_datasets,
                        log_file=result['data']['logFileURL'],
                        submitted=time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())
                    )
                )
                cache.set(cache_data.cache_key, asdict(cache_data), 3600 * 48)
                result['async_action_id'] = async_task.id
            except Exception as e:
                logger.error(f"File recovery log caching problem for dataset {dataset}: {e}")
        return result

    @_action_logger
    def create_disable_idds_action(self, task_id):
        task = ProductionTask.objects.get(id=task_id)
        if ActionStaging.objects.filter(task=task.id).exists():
            if task.total_files_finished > 0:
                step = task.step
                actions = StepAction.objects.filter(step=step.id, action=12, status__in=StepAction.ACTIVE_STATUS)
                action_exists = False
                for action in actions:
                    if action.get_config('task') == task_id:
                        action_exists = True
                        break
                if not action_exists:
                    new_action = StepAction()
                    new_action.step = step.id
                    new_action.action = 12
                    new_action.set_config({'task': int(task_id)})
                    new_action.attempt = 0
                    new_action.status = StepAction.STATUS.ACTIVE
                    new_action.request = step.request
                    new_action.create_time = timezone.now()
                    new_action.execution_time = timezone.now()
                    new_action.save()
                    return self.finishTask(task_id)
            else:
                if task.status == 'staging':
                    try:
                        dataset_stage = ActionStaging.objects.filter(task=task.id)[0].dataset_stage
                        ddm = DDM()
                        rule = ddm.get_rule(dataset_stage.rse)
                        if rule['locks_ok_cnt'] == 0:
                            ddm.delete_replication_rule(dataset_stage.rse)
                        else:
                            return self.resumeTask(task_id)
                        return True, ''
                    except Exception as e:
                        return False, str(e)
                else:
                    return False, 'Task has no finished jobs'
        return False, 'Command rejected: No staging rule is found'

    @_jedi_rule_decorator
    def alter_source_replication_rule(self, dataset, cancel=False, change_src_expr=False, source_rse: Optional[str] = None):
        try:
            if PandaDatasetStaging.objects.filter(dataset=dataset, status__in=[PandaDatasetStaging.STATUS.STAGING, PandaDatasetStaging.STATUS.QUEUED]).exists():
                dataset_stage = PandaDatasetStaging.objects.filter(dataset=dataset, status__in=[PandaDatasetStaging.STATUS.STAGING, PandaDatasetStaging.STATUS.QUEUED]).last()
                result = self.jedi_client.submit_change_staging_source(
                    dataset_stage.dataset,
                    None,
                    cancel,
                    change_src_expr,
                    source_rse
                )
                if dataset_stage.status == PandaDatasetStaging.STATUS.STAGING:
                    ddm = DDM()
                    rule = ddm.get_rule(dataset_stage.rse)
                    empty_source_rules = cache.get('EMPTY_SOURCE_RULES', [])
                    if not rule.get('source_replica_expression', '') and dataset_stage.rse not in empty_source_rules:
                        empty_source_rules.append(dataset_stage.rse)
                        cache.set('EMPTY_SOURCE_RULES', empty_source_rules, 3600*60)
                return result
            else:
                raise Exception('Rule ID not found')

        except Exception as e:
            return {'success': False, 'message': f'Command rejected: {e}'}

    @_jedi_rule_decorator
    def bypass_queue(self, dataset):
        try:
            if PandaDatasetStaging.objects.filter(dataset=dataset, status=DatasetStaging.STATUS.QUEUED).exists():
                dataset_stage = PandaDatasetStaging.objects.filter(dataset=dataset, status=DatasetStaging.STATUS.QUEUED).last()
                return self.jedi_client.force_to_staging(dataset_stage.dataset, None)
            else:
                raise Exception('Dataset not found in queue')
        except Exception as e:
            return {'success': False, 'message': f'Command rejected: {e}'}

    @_jedi_rule_decorator
    def change_destination(self, dataset):
        try:
            if PandaDatasetStaging.objects.filter(dataset=dataset).exists():
                dataset_stage = PandaDatasetStaging.objects.filter(dataset=dataset).last()
                return self.jedi_client.submit_change_staging_destination(dataset_stage.dataset, None)
            elif DatasetStaging.objects.filter(dataset=dataset, status=DatasetStaging.STATUS.STAGING).exists():
                dataset_stage = DatasetStaging.objects.get(dataset=dataset, status=DatasetStaging.STATUS.STAGING)
                if dataset_stage.staged_files == 0:
                    ddm = DDM()
                    ddm.delete_replication_rule(dataset_stage.rse)
                    return {'success': True, 'message': f'For dataset {dataset} rule deleted'}
                return {'success': False, 'message': f'For dataset {dataset} rule not deleted'}
            else:
                raise Exception('Dataset not found in DC')
        except Exception as e:
            return {'success': False, 'message': f'Command rejected: {e}'}

    @_jedi_rule_decorator
    def retire_unused_dc(self, dataset):
        try:
            if PandaDatasetStaging.objects.filter(dataset=dataset).exists():
                dataset_stage = PandaDatasetStaging.objects.filter(dataset=dataset).last()
                return self.jedi_client.retire_unused(dataset_stage.dataset, None)
            else:
                raise Exception('Dataset not found in DC')
        except Exception as e:
            return {'success': False, 'message': f'Command rejected: {e}'}

    @_action_logger
    def create_finish_reload_action(self, task_id):
        if not ProductionTask.objects.filter(id=task_id).exists():
            if TTask.objects.filter(id=task_id).exists():
                create_user_task(task_id)
            else:
                return False, 'Task not found'
        task = ProductionTask.objects.get(id=task_id)
        if (task.request_id == 300) or task.request.request_type == 'ANALYSIS':
            return_result = self.finishTask(task_id, True)
            if return_result[0]:
                task.set_hashtag(add_or_get_request_hashtag(self.HT_ANALYSIS_RELOAD))
            return return_result
        elif task.total_files_finished > 0:
            step = task.step
            actions = StepAction.objects.filter(step=step.id, action=13, status__in=['active','executing'])
            action_exists = False
            for action in actions:
                if action.get_config('task') == task_id:
                    return False, 'Command rejected: Finish-reload input already exist'
            if not action_exists:
                new_action = StepAction()
                new_action.step = step.id
                new_action.action = 13
                new_action.set_config({'task':int(task_id)})
                new_action.attempt = 0
                new_action.status = 'active'
                new_action.request = step.request
                new_action.create_time = timezone.now()
                new_action.execution_time = timezone.now()
                new_action.save()
                return self.finishTask(task_id, True)
        return False, 'Command rejected: No jobs are finished yet'

    @_action_logger
    def obsolete_task_output(self, task_id, output_format):
        task = ProductionTask.objects.get(id=task_id)
        if task.status in ProductionTask.OBSOLETE_READY_STATUS:
            output_datasets = list(task.output_non_log_datasets())
            for output_dataset in output_datasets:
                if f'.{output_format}.' in output_dataset:
                    ddm = DDM()
                    ddm.deleteDataset(output_dataset)
                    task.timestamp = timezone.now()
                    task.save()
        return True, ''


    @_action_logger
    def obsolete_task(self, task_id):
        task = ProductionTask.objects.get(id=task_id)
        if task.status in ProductionTask.OBSOLETE_READY_STATUS:
            task.status = ProductionTask.STATUS.OBSOLETE
            task.timestamp = timezone.now()
            task.save()
            output_datasets = list(task.output_non_log_datasets())
            ddm = DDM()
            for dataset in output_datasets:
                for container in ddm.list_parent_containers(dataset):
                    try:
                        ddm.delete_datasets_from_container(container, [dataset])
                    except Exception as e:
                        pass
        return True, ''


    def sync_jedi(self, task_id):
        sync_deft_jedi_task(task_id)
        return True, ''

    def debugAttr(self):
        return True, self.jedi_client.getUserAttr().get('data',{}).get('environment',{})

    @_action_logger
    def set_hashtag(self, task_id, hashtag_name):
        task = ProductionTask.objects.get(id=task_id)
        hashtag = add_or_get_request_hashtag(hashtag_name)
        task.set_hashtag(hashtag)
        task.timestamp = timezone.now()
        task.save()
        return True, ''

    @_action_logger
    def remove_hashtag(self, task_id, hashtag_name):
        task = ProductionTask.objects.get(id=task_id)
        hashtag = add_or_get_request_hashtag(hashtag_name)
        task.remove_hashtag(hashtag)
        task.timestamp = timezone.now()
        task.save()
        return True, ''

    @_action_logger
    def retry_new(self, task_id):
        raise NotImplementedError("Not yet implemented")

    @_action_logger
    def clean_task_carriages(self, task_id, output_formats):
        raise NotImplementedError("Not yet implemented")

    @_jedi_new_api_decorator
    def kill_jobs_in_task(self, task_id, jobs_id, code=None, keepUnmerged=False):
        return self.jedi_client.killJobs(jobs_id, code=code, keepUnmerged=keepUnmerged)

    def kill_jobs_without_task(self, jobs_id, code=None, keepUnmerged=False):
        return self.jedi_client.killJobs(jobs_id, code=code, keepUnmerged=keepUnmerged)

    @_jedi_new_api_decorator
    def set_jobs_debug(self, task_id, job_id, debug_mode=True):
        return self.jedi_client.setDebugMode(job_id, debug_mode)

@dataclass
class TaskActionAllowed():
    id: int
    action_allowed: bool = False
    user_allowed: bool = False

@dataclass
class RuleActionAllowed():
    dataset: str
    action_allowed: bool = False
    user_allowed: bool = False


def task_user_rights(username: str, user_fullname:str|None =None):
    user = user_for_username(username)
    return user, group_codes(user)


class TaskManagementAuthorisation():

    __user_permitions = {}
    CHANGE_PARAMETERS_ACTIONS = ['change_priority', 'change_ram_count', 'change_wall_time', 'change_cpu_time', 'change_core_count', 'change_split_rule']
    REASSIGN_ACTIONS = ['reassign_to_site', 'reassign_to_cloud', 'reassign_to_nucleus', 'reassign_to_share']

    @dataclass
    class __AuthorisationTask():
        id: int
        name: str = ''
        owner: str = ''
        status: str = ''
        phys_group: str = ''
        request_phys_group: str = ''
        request_type: str = ''
        is_analy: bool = False
        is_group_production: bool = False

    def define_allowed_task_actions(self):
        #All task actions
        for status in  ProductionTask.ALL_JEDI_STATUS:
            self.allowed_task_actions[status] = ['set_hashtag', 'remove_hashtag', 'sync_jedi', 'abort']
        #Active task actions
        for status in ProductionTask.ALL_JEDI_STATUS:
            if status not in (ProductionTask.NOT_RUNNING + [ProductionTask.STATUS.ABORTING, ProductionTask.STATUS.TOABORT]):
                self.allowed_task_actions[status].extend(['finish',
                                                            'pause_task', 'resume_task', 'trigger_task',
                                                            'avalanche_task', 'reload_input', 'release_task',
                                                            'increase_attempt_number', 'abort_unfinished_jobs',
                                                          'disable_idds', 'kill_job', 'retry', 'force_retry', 'finish_plus_reload',
                                                          'set_debug_jobs', 'kill_jobs_without_task', 'enable_job_cloning'] +
                                                         self.CHANGE_PARAMETERS_ACTIONS +
                                                         self.REASSIGN_ACTIONS)
            if status == ProductionTask.STATUS.FINISHED:
                self.allowed_task_actions[status].extend(['retry', 'force_retry', 'obsolete', 'obsolete_output', 'retry_new', 'finish', 'reload_input', 'disable_idds', 'finish_plus_reload'] +
                                                         self.CHANGE_PARAMETERS_ACTIONS +
                                                         self.REASSIGN_ACTIONS)
            if status == ProductionTask.STATUS.DONE:
                self.allowed_task_actions[status].extend(['obsolete',  'reload_input'])
            if status == ProductionTask.STATUS.OBSOLETE:
                self.allowed_task_actions[status].extend(['obsolete'])

        pass

    def check_task_allowed(self, status: str, action: str) -> bool:
        return action in self.allowed_task_actions.get(status, ())


    def get_task_info(self, task_id: int) -> __AuthorisationTask :
        task = self.__AuthorisationTask(id=task_id)
        if ProductionTask.objects.filter(id=task_id).exists():
            task_dict = ProductionTask.objects.values('username', 'name', 'status', 'request_id', 'phys_group',
                                                      'request__phys_group', 'request__request_type').get(id=task_id)
            task.owner = task_dict.get('username')
            task.name = task_dict.get('name')
            task.status = task_dict.get('status')
            task.phys_group = task_dict.get('phys_group')
            task.request_phys_group = task_dict.get('request__phys_group')
            task.request_type = task_dict.get('request__request_type') or ''
            task.is_group_production = (task_dict.get('request__request_type') == 'GROUP') and (task.phys_group not in ['VALI']) and (task.request_phys_group not in ['VALI'])
            task.is_analy = (task_dict.get('request_id') == 300) or task_dict.get('request__request_type') == 'ANALYSIS'
        else:
            task_dict = JediTasks.objects.values('username', 'taskname', 'status').get(id=task_id)
            task.owner = task_dict.get('username')
            task.name = task_dict.get('taskname')
            task.status = task_dict.get('status')
            task.is_analy = True
        if task.is_analy and task.name.startswith('group'):
                task.phys_group = task.name.split('.')[1]
                task.request_phys_group = task.phys_group
        return task

    def user_authorization(self, user: User, allowed_groups: [str], task: __AuthorisationTask, action: str, params, user_fullname, *, audit=True) -> bool:
        return can_task(user, allowed_groups, task, action, params, user_fullname, audit=audit)

    def additional_permissions(self, task: __AuthorisationTask, action: str) -> bool:
        if task.is_analy:
            if task.status in [ProductionTask.STATUS.FAILED, ProductionTask.STATUS.BROKEN] and action in ['retry', 'reload_input', 'force_retry']:
                return True
        return False

    def __task_action_check(self, task: __AuthorisationTask, user: User, allowed_groups: [str],  action: str, params, user_fullname, *, audit=True) -> (bool, bool):
        user_is_allowed = False
        task_is_allowed = self.check_task_allowed(task.status, action)
        if not task_is_allowed:
            task_is_allowed = self.additional_permissions(task, action)
        if task_is_allowed:
            user_is_allowed = self.user_authorization(user, allowed_groups, task, action, params, user_fullname, audit=audit)
        return task_is_allowed, user_is_allowed

    def rules_action_authorisation(self, datasets: str, username: str, action: str, params=None, user_fullname: str=None) -> (bool, bool):
        user, allowed_groups = task_user_rights(username, user_fullname)
        return [RuleActionAllowed(dataset, True, can_rule(user, dataset, action)) for dataset in datasets]


    def task_action_authorisation(self, task_id: int, username: str, action: str, params=None, user_fullname: str=None, *, audit=True) -> (bool, bool):
        user, allowed_groups = task_user_rights(username, user_fullname)
        task = self.get_task_info(task_id)
        return self.__task_action_check(task, user, allowed_groups, action, params, user_fullname, audit=audit)

    def tasks_action_authorisation(self, task_ids: List[int], username: str, action: str, params=None, user_fullname: str=None, *, delegated_by=None) -> List[TaskActionAllowed]:
        if delegated_by is not None:
            user, allowed_groups = delegated_task_user_rights(delegated_by, username, action, user_fullname)
        else:
            user, allowed_groups = task_user_rights(username)
        result = []
        for task_id in task_ids:
            task = self.get_task_info(task_id)
            action_allowed, user_allowed = self.__task_action_check(task, user, allowed_groups, action, params, user_fullname)
            result.append(TaskActionAllowed(task.id, action_allowed, user_allowed))
        return result

    def task_capabilities(self, task_id: int, username: str):
        user, groups = task_user_rights(username)
        task = self.get_task_info(task_id)
        actions = set(self.allowed_task_actions.get(task.status, ()))
        if task.is_analy and task.status in (ProductionTask.STATUS.FAILED, ProductionTask.STATUS.BROKEN):
            actions.update(('retry', 'reload_input', 'force_retry'))
        return {action: any(all(self.__task_action_check(task, user, groups, action, params, None, audit=False))
                            for params in task_parameter_candidates(action)) for action in actions}

    def __init__(self):
        self.allowed_task_actions = {}
        self.define_allowed_task_actions()


def permission_specific_params(username: str, action: str, params: list, task_ids=None) -> (str, list):
    if action == 'retry':
        try:
            user = User.objects.get(username=username)
            if len(params) < 6:
                return action, params
            if task_ids:
                manager = TaskManagementAuthorisation()
                permitted = all(can_access(user, 'task_privilege', 'retry_override',
                    object_id=task_id, facts=lambda: task_facts(manager.get_task_info(task_id)),
                    source='permission_specific_params', audit=False) for task_id in task_ids)
            else:
                permitted = can_access(user, 'task_privilege', 'retry_override', source='permission_specific_params', audit=False)
            if permitted:
                params[5] = True
                return action, params
        except:
            pass
    return action, params


@api_view(['POST'])
@authentication_classes((TokenAuthentication, BasicAuthentication, SessionAuthentication))
@permission_classes((IsAuthenticated,))
def tasks_action(request: Request):
    try:
        tasks_id = request.data['tasksID']
        action = request.data['action']
        params =  request.data['params']
        username = request.user.username
        user_fullname = None
        if 'user_fullname' in request.data:
             user_fullname = request.data['user_fullname']
        authentification_management = TaskManagementAuthorisation()
        action, params = permission_specific_params(username=username, action=action, params=params, task_ids=tasks_id)
        tasks_allowed = authentification_management.tasks_action_authorisation(tasks_id, username, action, params, user_fullname)
        for task_verified in tasks_allowed:
            if not task_verified.user_allowed or not task_verified.action_allowed:
                logger.error(f"Action {action} for user {username} is not allowed for task {tasks_id}")
                return Response({'action_sent':False, 'action_verification': [asdict(x) for x in tasks_allowed], 'result': None})
        comment = request.data['comment']
        executor = TaskActionExecutor(username, comment)
        result = []
        if params:
            for task in tasks_id:
                return_code, return_info = do_jedi_action(executor, task, action, *params)
                result.append({'task_id':task, 'return_code': return_code, 'return_info': return_info})
        else:
            for task in tasks_id:
                return_code, return_info = do_jedi_action(executor, task, action, None)
                result.append({'task_id':task, 'return_code': return_code, 'return_info': return_info})
        return Response({'action_sent':True, 'result': result, 'action_verification':None})
    except Exception as ex:
        return Response(data=f"Task action execution problem: {ex}", status=status.HTTP_400_BAD_REQUEST)

ASYNC_ACTIONS = {'alter_source_replication_rule': 4, 'change_destination': 4}


class ActionType:
    RULE_ACTION = 'rule'
    TASK_ACTION = 'task'

def submit_all_action_types(action_function, executor, item, action, params):
        if params:
            return_code, return_info, async_id = action_function(executor, item, action, *params)
        else:
            return_code, return_info, async_id = action_function(executor, item, action, None)
        lock_key = f'deft_action_{action}_{item}'
        DistributedLock.release_lock(lock_key)
        return return_code, return_info, async_id

@app.task(bind=True, base=ProdSysTask, time_limit=1200)
@ProdSysTask.set_task_name('read jedi log')
def read_jedi_log(self, log_url: str):
    SLEEP_TIME = 10
    http = urllib3.PoolManager()
    log_content = ''
    while True:
        response = http.request('GET', log_url, preload_content=False, decode_content=False)
        if response.status != 200:
            time.sleep(SLEEP_TIME)
            continue
        if response.status == 200:
            log_content = response.data.decode('utf-8')
            self.progress_message_update(1, additional_info={'log':log_content})
            if '\ndone\n' in log_content:
                break
        time.sleep(SLEEP_TIME)
    return log_content

@app.task(bind=True, base=ProdSysTask)
@ProdSysTask.set_task_name('async action')
def async_action(self, action_type: ActionType, action: str, username: str, comment: str, items: List[str], params: Optional[list]) -> List[Dict]:
    poll_interval_seconds = 5
    authorizer = TaskManagementAuthorisation()
    if action_type == ActionType.RULE_ACTION:
        checks = authorizer.rules_action_authorisation(items, username, action, params)
    elif action_type == ActionType.TASK_ACTION:
        checks = authorizer.tasks_action_authorisation(items, username, action, params)
    else:
        raise ValueError(f'Unknown action type: {action_type}')
    if not all(check.action_allowed and check.user_allowed for check in checks):
        for item in items:
            DistributedLock.release_lock(f'deft_action_{action}_{item}')
        return [{'return_code': False, 'return_info': 'Permission denied'}]
    executor = TaskActionExecutor(username, comment)

    if action_type == ActionType.RULE_ACTION:
        action_function = do_jedi_rule_action
        action_param_name =  'dataset'
    elif action_type == ActionType.TASK_ACTION:
        action_function = do_jedi_action
        action_param_name = 'task_id'
    else:
        raise ValueError(f'Unknown action type: {action_type}')
    result = []
    async_tasks = []
    done_tasks = 0
    for index, item in enumerate(items):
        return_code, return_info, async_id = submit_all_action_types(action_function, executor, item, action, params)
        if async_id:
            async_tasks.append({'async_id': async_id, action_param_name: item})
        else:
            result.append({action_param_name: item, 'return_code': return_code, 'return_info': return_info})
            done_tasks += 1
            self.progress_message_update(done_tasks,len(items))
    while len(async_tasks) > 0:
        pending_async_tasks = []
        for async_task_data in async_tasks:
            celery_task = AsyncResult(async_task_data['async_id'])
            if celery_task.status == 'SUCCESS':
                celery_result = celery_task.result or {}
                result.append({
                    action_param_name: async_task_data[action_param_name],
                    'return_code': celery_result.get('overall_status') == 'done',
                    'return_info': celery_result.get('message', '')
                })
                done_tasks += 1
            elif celery_task.status == 'FAILURE':
                result.append({
                    action_param_name: async_task_data[action_param_name],
                    'return_code': False,
                    'return_info': str(celery_task.result)
                })
                done_tasks += 1
            else:
                pending_async_tasks.append(async_task_data)
        async_tasks = pending_async_tasks
        self.progress_message_update(done_tasks, len(items))
        if async_tasks:
            time.sleep(poll_interval_seconds)
    return result


@api_view(['POST'])
@authentication_classes((TokenAuthentication, BasicAuthentication, SessionAuthentication))
@permission_classes((IsAuthenticated,))
def rules_action(request: Request):
    try:
        datasets = request.data['datasets']
        action = request.data['action']
        params =  request.data['params']
        username = request.user.username
        user_fullname = None
        if 'user_fullname' in request.data:
             user_fullname = request.data['user_fullname']
        authentification_management = TaskManagementAuthorisation()
        rules_allowed = authentification_management.rules_action_authorisation(datasets, username, action, params, user_fullname)
        for rule_verified in rules_allowed:
            if not rule_verified.user_allowed or not rule_verified.action_allowed:
                logger.error(f"Action {action} for user {username} is not allowed for datasets")
                return Response({'action_sent':False, 'action_verification': [asdict(x) for x in rules_allowed], 'result': None})
        comment = request.data['comment']
        executor = TaskActionExecutor(username, comment)
        result = []
        dataset_to_process = []
        locked_datasets = []
        for dataset in datasets:
            lock_key = f'deft_action_{action}_{dataset}'
            if DistributedLock.acquire_lock(lock_key, 10*60):
                dataset_to_process.append(dataset)
            else:
                locked_datasets.append(dataset)
        if len(locked_datasets) > 0:
            for dataset in locked_datasets:
                logger.error(f"dataset {dataset} is lokced")
                result.append({'dataset': dataset, 'return_code': False, 'return_info': f"dataset {dataset} is locked for actions"})
        async_id = None
        if action in ASYNC_ACTIONS:
            async_task = async_action.delay(ActionType.RULE_ACTION, action, username, comment, dataset_to_process, params)
            async_id = async_task.id
            return Response({'action_sent':True, 'async_id': async_id, 'result': result, 'action_verification':None})
        for dataset in dataset_to_process:
            return_code, return_info, async_id = submit_all_action_types(do_jedi_rule_action, executor, dataset, action, params)
            result.append({'dataset':dataset, 'return_code':return_code, 'return_info':return_info})
        return Response({'action_sent':True, 'result': result, 'action_verification':None, 'async_id': async_id})
    except Exception as ex:
        logger.error(f"Task action execution problem: {ex}")
        return Response(data=f"Task action execution problem: {ex}", status=status.HTTP_400_BAD_REQUEST)


def do_jedi_rule_action(action_executor, dataset, action, *args):
    action_translation = {
            'alter_source_replication_rule': action_executor.alter_source_replication_rule,
            'bypass_queue': action_executor.bypass_queue,
            'change_destination': action_executor.change_destination,
            'recovery_lost_files': action_executor.upload_file_recovery_request,
            'retire_unused_dc': action_executor.retire_unused_dc
        }
    if args == (None,):
         return action_translation[action](dataset)
    return action_translation[action](dataset, *args)

def do_jedi_action(action_executor, task_id, action, *args):
    action_translation = {
            'abort': action_executor.killTask,
            'finish': action_executor.finishTask,
            'change_priority': action_executor.changeTaskPriority,
            'reassign_to_site': action_executor.reassignTaskToSite,
            'reassign_to_cloud': action_executor.reassignTaskToCloud,
            'reassign_to_nucleus': action_executor.reassignTaskToNucleus,
            'reassign_to_share': action_executor.reassignShare,
            'retry': action_executor.retryTask,
            'force_retry': action_executor.retryTask,
            'change_ram_count': action_executor.changeTaskRamCount,
            'change_wall_time': action_executor.changeTaskWalltime,
            'change_cpu_time': action_executor.changeTaskCputime,
            'increase_attempt_number': action_executor.increaseAttemptNr,
            'abort_unfinished_jobs': action_executor.killUnfinishedJobs,
            'delete_output': action_executor.clean_task_carriages,
            'kill_job': action_executor.kill_jobs_in_task,
            'obsolete': action_executor.obsolete_task,
            'obsolete_output': action_executor.obsolete_task_output,
            'change_core_count': action_executor.changeTaskAttribute,
            'change_split_rule': action_executor.changeTaskSplitRule,
            'pause_task': action_executor.pauseTask,
            'resume_task': action_executor.resumeTask,
            'trigger_task': action_executor.triggerTaskBrokerage,
            'avalanche_task': action_executor.avalancheTask,
            'reload_input': action_executor.reloadInput,
            'retry_new': action_executor.retry_new,
            'set_hashtag': action_executor.set_hashtag,
            'remove_hashtag': action_executor.remove_hashtag,
            'sync_jedi': action_executor.sync_jedi,
            'disable_idds': action_executor.create_disable_idds_action,
            'finish_plus_reload': action_executor.create_finish_reload_action,
            'release_task': action_executor.release_task,
            'set_debug_jobs': action_executor.set_jobs_debug,
            'kill_jobs_without_task': action_executor.kill_jobs_without_task,
            'enable_job_cloning': action_executor.enable_job_cloning,
        }
    if args == (None,):
         return action_translation[action](task_id)
    return action_translation[action](task_id, *args)

def reload_analysis_tasks():
    tasks = HashTag.objects.get(hashtag=TaskActionExecutor.HT_ANALYSIS_RELOAD).tasks.all()
    for task in tasks:
        jedi_task = JediTasks.objects.get(id=task.id)
        if jedi_task.status in [ProductionTask.STATUS.FINISHED, ProductionTask.STATUS.DONE, ProductionTask.STATUS.FAILED]:
            action_executor = TaskActionExecutor('taskbot', 'Auto reload')
            action_executor.reloadInput(jedi_task.id)
            task.remove_hashtag(TaskActionExecutor.HT_ANALYSIS_RELOAD)
