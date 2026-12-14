import { ComponentFixture, TestBed } from '@angular/core/testing';
import { of } from 'rxjs';

import { McRequestSubmissionComponent } from './mc-request-submission.component';
import { MCCampaignSubmissionStructure, ProductionRequestService } from '../production-request.service';

describe('McRequestSubmissionComponent', () => {
  let component: McRequestSubmissionComponent;
  let fixture: ComponentFixture<McRequestSubmissionComponent>;
  const submitMCCampaignsSubmission = jasmine.createSpy('submitMCCampaignsSubmission').and.returnValue(of({
    description: 'Short description',
    ref_link: 'https://its.cern.ch/jira/browse/ATLINFR-1',
    phys_group: 'BPHY',
    long_description: 'Long description',
    cc: 'test@example.com',
    spreadsheet_configs: [],
  }));

  const mcCampaignSubmissionStructure: MCCampaignSubmissionStructure = {
    campaignProvenance: {
      'mc16 a': {evgen: 'mc16 a evgen', simul: 'mc16 a simul'},
      'mc20 a': {evgen: 'mc16 a evgen', simul: 'mc16 a simul'},
      'mc20 d': {evgen: 'mc16 c evgen', simul: 'mc16 c simul'},
      'mc20 e': {evgen: 'mc16 e evgen', simul: 'mc16 e simul'},
    },
    campaignParams: {
      'mc16 a simul': {
        campaign: 'mc16',
        subcampaign: 'a',
        step: 'simul',
        project_base: 'mc16a',
        energies: ['13600'],
        parent_steps: [],
      },
      'mc16 c simul': {
        campaign: 'mc16',
        subcampaign: 'c',
        step: 'simul',
        project_base: 'mc16c',
        energies: ['13000'],
        parent_steps: [],
      },
      'mc16 e simul': {
        campaign: 'mc16',
        subcampaign: 'e',
        step: 'simul',
        project_base: 'mc16e',
        energies: ['14000'],
        parent_steps: [],
      },
    },
  };

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      imports: [McRequestSubmissionComponent],
      providers: [
        {
          provide: ProductionRequestService,
          useValue: {
            getMCCampaignSubmissionStructure: () => of(mcCampaignSubmissionStructure),
            submitMCCampaignsSubmission,
          },
        },
      ],
    })
      .compileComponents();

    fixture = TestBed.createComponent(McRequestSubmissionComponent);
    component = fixture.componentInstance;
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  it('initializes subcampaign event ratios with a single default value', () => {
    const spreadsheetConfig = component.spreadsheetConfigs.at(0);

    expect(component.getSubCampaignEventRatios(spreadsheetConfig).value).toEqual([1]);
  });

  it('derives display subcampaigns from provenance values', () => {
    expect(component.campaignOptions).toEqual(['mc16', 'mc20']);
    expect(component.subCampaignOptionsByCampaign['mc20']).toEqual(['a', 'c-d', 'e']);
  });

  it('uses display subcampaigns to resolve provenance-backed energies', () => {
    const spreadsheetConfig = component.spreadsheetConfigs.at(0);

    spreadsheetConfig.patchValue({
      campaignCtrl: 'mc20',
      subCampaignCtrl: ['c-d'],
      startingStepCtrl: 'Simul',
    });

    expect(component.getEnergyOptionsForConfig(spreadsheetConfig)).toEqual(['13000']);
  });

  it('rejects last steps before the starting step', () => {
    const spreadsheetConfig = component.spreadsheetConfigs.at(0);

    spreadsheetConfig.patchValue({
      startingStepCtrl: 'Simul',
      lastStepCtrl: 'Evgen',
    });

    expect(spreadsheetConfig.hasError('invalidStepOrder')).toBeTrue();
  });

  it('accepts last steps equal to or after the starting step', () => {
    const spreadsheetConfig = component.spreadsheetConfigs.at(0);

    spreadsheetConfig.patchValue({
      startingStepCtrl: 'Simul',
      lastStepCtrl: 'Recon',
    });
    expect(spreadsheetConfig.hasError('invalidStepOrder')).toBeFalse();

    spreadsheetConfig.patchValue({
      lastStepCtrl: 'Simul',
    });
    expect(spreadsheetConfig.hasError('invalidStepOrder')).toBeFalse();
  });

  it('expands subcampaign event ratios to match selected subcampaigns when more than two are selected', () => {
    const spreadsheetConfig = component.spreadsheetConfigs.at(0);

    spreadsheetConfig.patchValue({
      campaignCtrl: 'mc20',
      subCampaignCtrl: ['a', 'c-d', 'e'],
    });

    expect(component.shouldShowSubCampaignEventRatios(spreadsheetConfig)).toBeTrue();
    expect(component.getSubCampaignEventRatios(spreadsheetConfig).value).toEqual([1, 1, 1]);
  });

  it('resets subcampaign event ratios to a single default value when two or fewer are selected', () => {
    const spreadsheetConfig = component.spreadsheetConfigs.at(0);

    spreadsheetConfig.patchValue({
      campaignCtrl: 'mc20',
      subCampaignCtrl: ['a', 'c-d', 'e'],
    });
    component.getSubCampaignEventRatios(spreadsheetConfig).at(0)?.setValue(2.5);

    spreadsheetConfig.patchValue({
      subCampaignCtrl: ['a', 'c-d'],
    });

    expect(component.shouldShowSubCampaignEventRatios(spreadsheetConfig)).toBeFalse();
    expect(component.getSubCampaignEventRatios(spreadsheetConfig).value).toEqual([1]);
  });

  it('submits combined first-step and spreadsheet-config data through the service', () => {
    const spreadsheetConfig = component.spreadsheetConfigs.at(0);
    const spreadsheetFile = new File(['content'], 'campaign.xlsx');

    component.firstStepFormGroup.patchValue({
      descriptionCtrl: 'Short description',
      refLinkCtrl: 'https://its.cern.ch/jira/browse/ATLINFR-1',
      physGroupCtrl: 'BPHY',
      longDescriptionCtrl: 'Long description',
      ccCtrl: 'test@example.com',
    });
    spreadsheetConfig.patchValue({
      campaignCtrl: 'mc20',
      subCampaignCtrl: ['a'],
      startingStepCtrl: 'Simul',
      lastStepCtrl: 'Recon',
      energyCtrl: '13600',
      simulationTypeCtrl: 'full sim',
      spreadsheetCtrl: 'https://docs.google.com/spreadsheets/d/test',
    });
    spreadsheetConfig.get('spreadsheetFileCtrl')?.setValue(spreadsheetFile);

    component.submit();

    expect(submitMCCampaignsSubmission).toHaveBeenCalledTimes(1);
    const [firstStepValue, spreadsheetConfigsValue] = submitMCCampaignsSubmission.calls.mostRecent().args;
    expect(firstStepValue).toEqual(jasmine.objectContaining({
      descriptionCtrl: 'Short description',
      refLinkCtrl: 'https://its.cern.ch/jira/browse/ATLINFR-1',
      physGroupCtrl: 'BPHY',
      longDescriptionCtrl: 'Long description',
      ccCtrl: 'test@example.com',
    }));
    expect(spreadsheetConfigsValue).toEqual([
      jasmine.objectContaining({
        campaignCtrl: 'mc20',
        subCampaignCtrl: ['a'],
        startingStepCtrl: 'Simul',
        lastStepCtrl: 'Recon',
        energyCtrl: '13600',
        simulationTypeCtrl: 'full sim',
        spreadsheetCtrl: 'https://docs.google.com/spreadsheets/d/test',
        spreadsheetFileCtrl: spreadsheetFile,
      }),
    ]);
    expect(component.submissionSucceeded).toBeTrue();
  });
});
