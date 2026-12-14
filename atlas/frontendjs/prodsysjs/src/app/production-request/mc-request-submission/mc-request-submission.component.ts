import { Component, OnInit, inject } from '@angular/core';
import {
  AbstractControl,
  FormArray,
  FormBuilder,
  FormGroup,
  ReactiveFormsModule,
  ValidationErrors,
  ValidatorFn,
  Validators
} from "@angular/forms";
import {MatStepperModule} from "@angular/material/stepper";
import {MatFormFieldModule} from "@angular/material/form-field";
import {MatInputModule} from "@angular/material/input";
import {MatButtonModule} from "@angular/material/button";
import {MatSelectModule} from "@angular/material/select";
import {PRODSYS_CONSTANTS} from "../../common/constants/tasks_constants";
import {
  MCCampaignSubmissionFirstStepFormValue,
  MCCampaignSubmissionSpreadsheetConfigFormValue,
  MCCampaignSubmissionStructure,
  ProductionRequestService
} from "../production-request.service";
import {RouterLink} from "@angular/router";

@Component({
    selector: 'app-mc-request-submission',
  imports: [
    MatStepperModule,
    ReactiveFormsModule,
    MatFormFieldModule,
    MatInputModule,
    MatButtonModule,
    MatSelectModule,
    RouterLink
  ],
    templateUrl: './mc-request-submission.component.html',
    styleUrl: './mc-request-submission.component.css'
})
export class McRequestSubmissionComponent implements OnInit {
  private _form_builder = inject(FormBuilder);
  private productionRequestService = inject(ProductionRequestService);

  isLinear = false;
  firstStepFormGroup: FormGroup;
  secondFormGroup: FormGroup;
  thirdFormGroup: FormGroup;

  campaignOptions: string[] = [];
  subCampaignOptionsByCampaign: Record<string, string[]> = {};
  subCampaignKeyByDisplayByCampaign: Record<string, Record<string, string>> = {};
  startingStepOptions = ['Evgen', 'Simul', 'Recon'];
  campaignProvenance: Record<string, Record<string, string>> = {};
  campaignParams: Record<string, { project_base: string; energies: string[] }> = {};
  submitting = false;
  submissionSucceeded = false;
  submissionError = '';

  ngOnInit() {
    this.firstStepFormGroup = this._form_builder.group({
      descriptionCtrl: ['', Validators.required],
      refLinkCtrl: ['', Validators.required],
      physGroupCtrl: ['', Validators.required],
      longDescriptionCtrl: ['', Validators.required],
      ccCtrl: [''],
    });

    this.secondFormGroup = this._form_builder.group({
      spreadsheetConfigs: this._form_builder.array([this.createSpreadsheetConfigGroup()]),
    });

    this.thirdFormGroup = this._form_builder.group({
      energyCtrl: ['', Validators.required],
    });

    this.productionRequestService.getMCCampaignSubmissionStructure().subscribe({
      next: (structure: MCCampaignSubmissionStructure) => {
        this.campaignProvenance = structure.campaignProvenance ?? {};
        this.campaignParams = structure.campaignParams ?? {};

        const campaignSet = new Set<string>();
        const subCampaignsByCampaign = new Map<string, Set<string>>();
        const subCampaignKeysByCampaign = new Map<string, Map<string, string>>();
        for (const [key, provenanceByStep] of Object.entries(this.campaignProvenance)) {
          const {campaign, subCampaign} = this.parseCampaignReference(key);
          if (campaign) {
            campaignSet.add(campaign);
          }
          if (campaign && subCampaign) {
            if (!subCampaignsByCampaign.has(campaign)) {
              subCampaignsByCampaign.set(campaign, new Set<string>());
            }
            if (!subCampaignKeysByCampaign.has(campaign)) {
              subCampaignKeysByCampaign.set(campaign, new Map<string, string>());
            }
            const displaySubCampaign = this.getDisplaySubCampaign(subCampaign, provenanceByStep);
            subCampaignsByCampaign.get(campaign)?.add(displaySubCampaign);
            subCampaignKeysByCampaign.get(campaign)?.set(displaySubCampaign, subCampaign);
          }
        }
        this.campaignOptions = Array.from(campaignSet).sort();
        this.subCampaignOptionsByCampaign = Array.from(subCampaignsByCampaign.entries()).reduce(
          (accumulator, [campaign, subCampaigns]) => {
            accumulator[campaign] = Array.from(subCampaigns).sort();
            return accumulator;
          },
          {} as Record<string, string[]>
        );
        this.subCampaignKeyByDisplayByCampaign = Array.from(subCampaignKeysByCampaign.entries()).reduce(
          (accumulator, [campaign, subCampaignKeys]) => {
            accumulator[campaign] = Object.fromEntries(subCampaignKeys.entries());
            return accumulator;
          },
          {} as Record<string, Record<string, string>>
        );
      },
      error: () => {
        this.campaignOptions = [];
        this.subCampaignOptionsByCampaign = {};
        this.subCampaignKeyByDisplayByCampaign = {};
      }
    });
  }

  get spreadsheetConfigs(): FormArray<FormGroup> {
    return this.secondFormGroup.get('spreadsheetConfigs') as FormArray<FormGroup>;
  }

  getSpreadsheetConfigLabel(config: AbstractControl): string|undefined {
    const subCampaigns = this.getSelectedSubCampaigns(config);
    if (! config.get('campaignCtrl')?.value || subCampaigns.length === 0){
      return undefined;
    }
    const campaign = String(config.get('campaignCtrl')?.value ?? '—');
    return `${campaign}:${subCampaigns.join(', ')}`;
  }

  getSpreadsheetConfigAnchorId(index: number): string {
    return `spreadsheet-config-${index}`;
  }

  private spreadsheetSourceValidator(): ValidatorFn {
    return (control: AbstractControl): ValidationErrors | null => {
      const spreadsheetLink = control.get('spreadsheetCtrl')?.value;
      const spreadsheetFile = control.get('spreadsheetFileCtrl')?.value;
      return spreadsheetLink || spreadsheetFile ? null : {spreadsheetSourceRequired: true};
    };
  }

  private stepOrderValidator(): ValidatorFn {
    return (control: AbstractControl): ValidationErrors | null => {
      const startingStep = String(control.get('startingStepCtrl')?.value ?? '');
      const lastStep = String(control.get('lastStepCtrl')?.value ?? '');
      if (!startingStep || !lastStep) {
        return null;
      }

      const startingStepIndex = this.startingStepOptions.indexOf(startingStep);
      const lastStepIndex = this.startingStepOptions.indexOf(lastStep);
      if (startingStepIndex === -1 || lastStepIndex === -1 || lastStepIndex >= startingStepIndex) {
        return null;
      }

      return {invalidStepOrder: true};
    };
  }

  createSpreadsheetConfigGroup(): FormGroup {
    const group = this._form_builder.group(
      {
        campaignCtrl: ['', Validators.required],
        subCampaignCtrl: this._form_builder.nonNullable.control<string[]>([], Validators.required),
        subCampaignEventRatiosCtrl: this._form_builder.array([
          this._form_builder.nonNullable.control(1.0),
        ]),
        startingStepCtrl: ['', Validators.required],
        lastStepCtrl: ['', Validators.required],
        energyCtrl: ['', Validators.required],
        simulationTypeCtrl: ['', Validators.required],
        spreadsheetCtrl: [''],
        spreadsheetFileCtrl: [null],
        useFirstSpreadsheetCtrl: [false],
        ratioCtrl: [{value: undefined, disabled: true}],
      },
      {validators: [this.spreadsheetSourceValidator(), this.stepOrderValidator()]}
    );

    group.get('campaignCtrl')?.valueChanges.subscribe(() => {
      const selectedSubCampaigns = this.getSelectedSubCampaigns(group);
      const availableSubCampaigns = this.getSubCampaignOptionsForConfig(group);
      const filteredSubCampaigns = selectedSubCampaigns.filter((subCampaign) => availableSubCampaigns.includes(subCampaign));
      if (filteredSubCampaigns.length !== selectedSubCampaigns.length) {
        group.patchValue({subCampaignCtrl: filteredSubCampaigns});
      }
    });

    group.get('subCampaignCtrl')?.valueChanges.subscribe(() => {
      this.syncSubCampaignEventRatios(group);
    });

    // Keep energy selection consistent when campaign/subcampaign/step changes.
    ['campaignCtrl', 'subCampaignCtrl', 'startingStepCtrl'].forEach((field) => {
      group.get(field)?.valueChanges.subscribe(() => {
        const energyCtrl = group.get('energyCtrl');
        const energies = this.getEnergyOptionsForConfig(group);
        if (!energies.includes(String(energyCtrl?.value ?? ''))) {
          energyCtrl?.setValue('');
        }
      });
    });

    // Enable/disable ratio and spreadsheet link based on useFirstSpreadsheet checkbox
    group.get('useFirstSpreadsheetCtrl')?.valueChanges.subscribe((checked) => {
      const ratioCtrl = group.get('ratioCtrl');
      const spreadsheetCtrl = group.get('spreadsheetCtrl');
      if (checked) {
        ratioCtrl?.enable();
        spreadsheetCtrl?.disable();
      } else {
        ratioCtrl?.disable();
        ratioCtrl?.setValue(undefined);
        spreadsheetCtrl?.enable();
      }
    });

    return group;
  }

  hasInvalidStepOrder(config: AbstractControl): boolean {
    const startingStepControl = config.get('startingStepCtrl');
    const lastStepControl = config.get('lastStepCtrl');
    return Boolean(
      config.hasError('invalidStepOrder') &&
      ((startingStepControl?.touched ?? false) || (lastStepControl?.touched ?? false))
    );
  }

  getSelectedSubCampaigns(config: AbstractControl): string[] {
    const value = config.get('subCampaignCtrl')?.value;
    if (!value) {
      return [];
    }

    const subCampaigns = Array.isArray(value) ? value : [value];
    return subCampaigns.map((subCampaign) => String(subCampaign)).filter((subCampaign) => subCampaign.length > 0);
  }

  getSubCampaignEventRatios(config: AbstractControl): FormArray {
    return config.get('subCampaignEventRatiosCtrl') as FormArray;
  }

  shouldShowSubCampaignEventRatios(config: AbstractControl): boolean {
    return this.getSelectedSubCampaigns(config).length >= 2;
  }

  private syncSubCampaignEventRatios(config: AbstractControl): void {
    const ratiosControl = this.getSubCampaignEventRatios(config);
    const targetLength = this.shouldShowSubCampaignEventRatios(config) ? this.getSelectedSubCampaigns(config).length : 1;
    while (ratiosControl.length < targetLength) {
      ratiosControl.push(this._form_builder.nonNullable.control(1.0));
    }
    while (ratiosControl.length > targetLength) {
      ratiosControl.removeAt(ratiosControl.length - 1);
    }
    if (targetLength === 1 && Number(ratiosControl.at(0)?.value) !== 1.0) {
      ratiosControl.at(0)?.setValue(1.0);
    }
  }

  private parseCampaignReference(value: string): {campaign: string; subCampaign: string} {
    const [campaign = '', subCampaign = ''] = String(value).trim().split(/\s+/, 3);
    return {campaign, subCampaign};
  }

  private getDisplaySubCampaign(subCampaign: string, provenanceByStep: Record<string, string>): string {
    const provenanceReference = Object.values(provenanceByStep).find((value) => Boolean(value));
    const {subCampaign: provenanceSubCampaign} = this.parseCampaignReference(provenanceReference ?? '');
    if (!provenanceSubCampaign || provenanceSubCampaign === subCampaign) {
      return subCampaign;
    }
    return `${provenanceSubCampaign}-${subCampaign}`;
  }

  private resolveSubCampaignKey(campaign: string, subCampaign: string): string {
    return this.subCampaignKeyByDisplayByCampaign[campaign]?.[subCampaign] ?? subCampaign;
  }

  private getCampaignParamsKeys(campaign: string, subCampaigns: string[], startingStep: string): string[] {
    if (!campaign || !startingStep || subCampaigns.length === 0) {
      return [];
    }

    const stepKey = startingStep.toLowerCase();
    return subCampaigns.map((subCampaign) => {
      const provenanceKey = `${campaign} ${this.resolveSubCampaignKey(campaign, subCampaign)}`;
      const provenance = this.campaignProvenance[provenanceKey];
      return provenance?.[stepKey] ?? `${campaign} ${subCampaign} ${stepKey}`;
    });
  }

  getEnergyOptionsForConfig(config: AbstractControl): string[] {
    const campaign = String(config.get('campaignCtrl')?.value ?? '');
    const subCampaigns = this.getSelectedSubCampaigns(config);
    const startingStep = String(config.get('startingStepCtrl')?.value ?? '');
    const paramsKeys = this.getCampaignParamsKeys(campaign, subCampaigns, startingStep);
    if (paramsKeys.length === 0) {
      return [];
    }
    const energies = this.campaignParams[paramsKeys[0]]?.energies ?? [];
    return Array.from(new Set(energies.map((x) => String(x))));
  }

  getSubCampaignOptionsForConfig(config: AbstractControl): string[] {
    const campaign = String(config.get('campaignCtrl')?.value ?? '');
    return this.subCampaignOptionsByCampaign[campaign] ?? [];
  }

  getProjectForConfig(config: AbstractControl, stepControlName: 'startingStepCtrl' | 'lastStepCtrl'): string {
    const campaign = String(config.get('campaignCtrl')?.value ?? '');
    const subCampaigns = this.getSelectedSubCampaigns(config);
    const selectedStep = String(config.get(stepControlName)?.value ?? '');
    const energy = String(config.get('energyCtrl')?.value ?? '');
    const paramsKeys = this.getCampaignParamsKeys(campaign, subCampaigns, selectedStep);
    if (paramsKeys.length === 0 || !energy) {
      return '';
    }

    const projects = paramsKeys
      .map((paramsKey) => this.campaignParams[paramsKey]?.project_base)
      .filter((projectBase): projectBase is string => Boolean(projectBase))
      .map((projectBase) => `${projectBase}_${this.energyToProjectSuffix(energy)}`);

    return Array.from(new Set(projects)).join(', ');
  }

  getFirstStepProjectForConfig(config: AbstractControl): string {
    return this.getProjectForConfig(config, 'startingStepCtrl');
  }

  getLastStepProjectForConfig(config: AbstractControl): string {
    return this.getProjectForConfig(config, 'lastStepCtrl');
  }

  private energyToProjectSuffix(energy: string): string {
    const valueGeV = Number(energy);
    if (!Number.isFinite(valueGeV) || valueGeV <= 0) {
      return energy;
    }
    const valueTeV = valueGeV / 1000;
    if (Number.isInteger(valueTeV)) {
      return `${valueTeV}TeV`;
    }
    return `${String(valueTeV).replace('.', 'p')}TeV`;
  }

  onSpreadsheetFileSelected(index: number, event: Event): void {
    const input = event.target as HTMLInputElement;
    const file = input.files && input.files.length > 0 ? input.files[0] : null;
    const group = this.spreadsheetConfigs.at(index);
    group.get('spreadsheetFileCtrl')?.setValue(file);
    group.get('spreadsheetFileCtrl')?.markAsTouched();
    group.updateValueAndValidity();
  }

  addSpreadsheetConfig(): void {
    this.spreadsheetConfigs.push(this.createSpreadsheetConfigGroup());
  }

  removeSpreadsheetConfig(index: number): void {
    if (this.spreadsheetConfigs.length > 1) {
      this.spreadsheetConfigs.removeAt(index);
    }
  }

  submit(): void {
    if (this.firstStepFormGroup.invalid || this.secondFormGroup.invalid) {
      this.firstStepFormGroup.markAllAsTouched();
      this.secondFormGroup.markAllAsTouched();
      return;
    }

    this.submitting = true;
    this.submissionSucceeded = false;
    this.submissionError = '';

    const firstStepFormGroupData = this.firstStepFormGroup.getRawValue() as MCCampaignSubmissionFirstStepFormValue;
    const spreadsheetConfigsData = this.spreadsheetConfigs.controls.map(
      (config) => config.getRawValue() as MCCampaignSubmissionSpreadsheetConfigFormValue
    );

    this.productionRequestService.submitMCCampaignsSubmission(firstStepFormGroupData, spreadsheetConfigsData).subscribe({
      next: () => {
        this.submitting = false;
        this.submissionSucceeded = true;
      },
      error: (error: {error?: {error?: string} | string; message?: string}) => {
        this.submitting = false;
        const responseError = error?.error;
        if (typeof responseError === 'string') {
          this.submissionError = responseError;
          return;
        }
        if (responseError && typeof responseError === 'object' && typeof responseError.error === 'string') {
          this.submissionError = responseError.error;
          return;
        }
        this.submissionError = error?.message ?? 'Submission failed';
      }
    });
  }

  resetSubmissionState(): void {
    this.submitting = false;
    this.submissionSucceeded = false;
    this.submissionError = '';
  }

  protected readonly PRODSYS_CONSTANTS = PRODSYS_CONSTANTS;
}
