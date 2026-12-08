from django.urls import  re_path

from atlas.analysis_tasks.views import prepare_template_from_task, create_template, get_template, get_analysis_request, \
    save_template_changes, update_source_tar, get_all_patterns, create_analysis_request, analysis_request_action, \
    get_analysis_request_stat, get_analysis_request_output_datasets_names, get_analysis_task_preview, \
    get_analysis_pattern_view, get_derivation_slices, get_analysis_request_hashtags, \
    add_delete_analysis_request_hashtag, get_analysis_scopes_by_user, get_analysis_container_scopes, \
    register_analysis_output_container
from atlas.dkb.views import simple_dkb_search, dkb_events_per_campaign
from atlas.gpdeletion.views import ListGroupProductionDeletionForUsersView, all_datasests_to_delete, extension_api, \
    extension_container_api, group_production_datasets_full, physics_container_index, create_physics_container_in_ami
from atlas.prestage.views import data_carousel_config
from atlas.prodtask.train_views import derivation_phys_patterns
from atlas.prodtask_api.views import *
from atlas.prodtask_api.production_requests import production_requests
from atlas.production_request.eventpicking import create_or_update_ep_request, ep_requests
from atlas.production_request.views import form_pattern_for_derivation_request_extension, extend_derivation_request, \
    pattern_slices_derivation_request, mc_subcampaign_stats, production_request_outputs, pileup_task_provenance, \
    dataset_info, get_stuck_files, did_type
from atlas.special_workflows.views import request_results, clone_active_learning_request
from atlas.task_action.files_recovery import dataset_lost_file_info
from atlas.task_action.task_management import tasks_action, rules_action

app_name='prodtask_api'


urlpatterns = [
    re_path(r'^production_requests/$', production_requests, name='production_requests'),


    re_path(r'^create_slice/$', create_slice, name='create_slice'),
    re_path(r'^test_api/$', test_api, name='test_api'),
    re_path(r'^derivation_phys_patterns/$', derivation_phys_patterns, name='derivation_phys_patterns'),

    re_path(r'^tasks_action/$', tasks_action, name='tasks_action'),
    re_path(r'^rules_action/$', rules_action, name='rules_action'),

    re_path(r'^gp_deletions_containers/$', ListGroupProductionDeletionForUsersView.as_view(), name='gp_deletions_containers'),
    re_path(r'^datasests_to_delete/$', all_datasests_to_delete, name='all_datasests_to_delete'),
    re_path(r'^gp_extension/$', extension_api, name='extension_api'),
    re_path(r'^gp_extension_period_container/$', extension_container_api, name='extension_container_api'),
    re_path(r'^gp_deletions_containers_cached/$', group_production_datasets_full, name='group_production_datasets_full'),
    re_path(r'^production_requet_results/(?P<production_request>\d+)/$', request_results, name='request_results'),
    re_path(r'^clone_AL_request/$', clone_active_learning_request, name='clone_active_learning_request'),
    re_path(r'^recreate_deleted_dataset/$', recreate_delete_dataset, name='recreate_delete_dataset'),
    re_path(r'^is_stage_rule_stuck_because_of_tape/$', is_stage_rule_stuck_because_of_tape,
        name='is_stage_rule_stuck_because_of_tape'),
    re_path(r'^prepare_template_from_task/$', prepare_template_from_task, name='prepare_template_from_task'),
    re_path(r'^create_template/$', create_template, name='create_template'),
    re_path(r'^get_template/$', get_template, name='get_template'),
    re_path(r'^save_template_changes/$', save_template_changes, name='save_template_changes'),
    re_path(r'^update_source_tar/$', update_source_tar, name='update_source_tar'),
    re_path(r'^get_all_templates/$', get_all_patterns, name='get_all_patterns'),

    re_path(r'^create_analysis_request/$', create_analysis_request, name='create_analysis_request'),
    re_path(r'^analysis_request_action/$', analysis_request_action, name='analysis_request_action'),
    re_path(r'^analysis_request_stats/$', get_analysis_request_stat, name='get_analysis_request_stat'),

    re_path(r'^get_analysis_request/$', get_analysis_request, name='get_analysis_request'),
    re_path(r'^get_analysis_request_output_datasets_names/$', get_analysis_request_output_datasets_names, name='get_analysis_request_output_datasets_names'),
    re_path(r'^get_analysis_container_scopes/$', get_analysis_container_scopes, name='get_analysis_container_scopes'),
    re_path(r'^register_analysis_output_container/$', register_analysis_output_container, name='register_analysis_output_container'),
    re_path(r'^get_analysis_task_preview/$', get_analysis_task_preview, name='get_analysis_task_preview'),
    re_path(r'^get_analysis_pattern_view/$', get_analysis_pattern_view, name='get_analysis_pattern_view'),
    re_path(r'^get_derivation_slices/$', get_derivation_slices, name='get_derivation_slices'),
    re_path(r'^get_analysis_request_hashtags/$', get_analysis_request_hashtags, name='get_analysis_request_hashtags'),
    re_path(r'^get_analysis_scopes_by_user/$', get_analysis_scopes_by_user, name='get_analysis_scopes_by_user'),
    re_path(r'^add_delete_analysis_request_hashtag/$', add_delete_analysis_request_hashtag, name='add_delete_analysis_request_hashtag'),
    re_path(r'^data_carousel_config/$', data_carousel_config, name='data_carousel_config'),
    re_path(r'^form_pattern_for_derivation_request_extension/$', form_pattern_for_derivation_request_extension, name='form_pattern_for_derivation_request_extension'),
    re_path(r'^extend_derivation_request/$', extend_derivation_request, name='extend_derivation_request'),
    re_path(r'^pattern_slices_derivation_request/$', pattern_slices_derivation_request, name='pattern_slices_derivation_request'),
    re_path(r'^physics_container_index/$', physics_container_index,
            name='physics_container_index'),
    re_path(r'^mc_subcampaign_stats/$', mc_subcampaign_stats,
            name='mc_subcampaign_stats'),
    re_path(r'^create_physic_containers/$', create_physics_container_in_ami,
            name='create_physic_containers'),
    re_path(r'^deft_request/(?P<request_id>\d+)/$', deft_legacy_request,
            name='deft_legacy_request'),
    re_path(r'^production_request_outputs/(?P<requestID>\d+)/$', production_request_outputs,
            name='production_request_outputs'),
    re_path(r'^dsid_info/$', dsid_info,
            name='dsid_info'),
    re_path(r'^reprocessing_request_patch_info/(?P<requestID>\d+)/$', reprocessing_request_patch_info,
            name='reprocessing_request_patch_info'),
    re_path(r'^patch_reprocessing_request/(?P<requestID>\d+)/$', patch_reprocessing_request,
            name='patch_reprocessing_request'),
    re_path(r'^stage_profile/(?P<taskID>\d+)/$', stage_profile,
            name='stage_profile'),
    re_path(r'^pileup_task_provenance/(?P<taskID>\d+)/$', pileup_task_provenance,
            name='pileup_task_provenance'),
    re_path(r'^unavailable_datasets_info/$', unavailable_datasets_info,
            name='unavailable_datasets_info'),
    re_path(r'^deleted_datasets_info/$', deleted_datasets_info,
            name='deleted_datasets_info'),
    re_path(r'^request_recreation/$', request_recreation,
            name='request_recreation'),
    re_path(r'^get_all_recovery_requests/$', get_all_recovery_requests,
            name='get_all_recovery_requests'),
    re_path(r'^submit_recreation/$', submit_recreation,
            name='submit_recreation'),
    re_path(r'^config_parameter/(?P<name>\w+)/$', config_parameter,
            name='config_parameter'),
    re_path(r'^set_config_parameter/(?P<name>\w+)/$', set_config_parameter,
            name='set_config_parameter'),
    re_path(r'^dataset_info/$', dataset_info, name='dataset_info'),
    re_path(r'^get_stuck_files/$', get_stuck_files, name='get_stuck_files'),
    re_path(r'^get_did_type/$', did_type, name='get_did_type'),
    re_path(r'^dataset_lost_file_info/$', dataset_lost_file_info, name='dataset_lost_file_info'),
    re_path(r'^tasks_ids_by_hashstag/(?P<hashtag>\w+)/$', tasks_ids_by_hashstag, name='tasks_ids_by_hashstag'),
    re_path(r'^sample_output_containers_by_hashstag/(?P<hashtag>\w+)/$', sample_output_containers_by_hashstag, name='sample_output_containers_by_hashstag'),
    re_path(r'^update_deriv_sample_containers/$', update_deriv_sample_containers,
            name='update_deriv_sample_containers'),
    re_path(r'^simple_dkb_search/$', simple_dkb_search,
            name='simple_dkb_search'),
    re_path(r'^dkb_events_per_campaign/$', dkb_events_per_campaign,
            name='dkb_events_per_campaign'),
    re_path(r'^create_ep_request/$', create_or_update_ep_request,
            name='create_or_update_ep_request'),
    re_path(r'^ep_requests/$', ep_requests,
            name='ep_requests'),
    re_path(r'^stuck_staging_files_by_tape/$', stuck_staging_files_by_tape,
            name='stuck_staging_files_by_tape'),


]
