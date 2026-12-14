import { provideHttpClient } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { provideRouter } from '@angular/router';

import { LostFilesRecoveryComponent } from './lost-files-recovery.component';

describe('LostFilesRecoveryComponent', () => {
  let component: LostFilesRecoveryComponent;
  let fixture: ComponentFixture<LostFilesRecoveryComponent>;
  let http: HttpTestingController;

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      imports: [LostFilesRecoveryComponent],
      providers: [provideHttpClient(), provideHttpClientTesting(), provideRouter([])]
    })
    .compileComponents();

    fixture = TestBed.createComponent(LostFilesRecoveryComponent);
    http = TestBed.inject(HttpTestingController);
    component = fixture.componentInstance;
    fixture.detectChanges();
  });

  afterEach(() => http.verify());

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  it('shows the dataset error and clears it when checking another dataset', async () => {
    fixture.componentRef.setInput('dataset', 'container');
    fixture.detectChanges();
    http.expectOne('/api/dataset_lost_file_info/?dataset=container')
      .flush({error: 'container is not a dataset'}, {status: 400, statusText: 'Bad Request'});
    await fixture.whenStable();
    fixture.detectChanges();

    const page = fixture.nativeElement;
    expect(page.querySelector('[role="alert"] span').textContent.trim()).toBe('container is not a dataset');
    expect(page.querySelector('.task-grid')).toBeNull();
    expect(page.querySelector('mat-progress-spinner')).toBeNull();

    fixture.componentRef.setInput('dataset', 'another');
    fixture.detectChanges();
    expect(page.querySelector('[role="alert"]')).toBeNull();
    expect(page.querySelector('mat-progress-spinner')).toBeTruthy();
    const message = 'Child task 123 is in status running, should be done or finished';
    http.expectOne('/api/dataset_lost_file_info/?dataset=another')
      .flush({error: message}, {status: 500, statusText: 'Internal Server Error'});
    await fixture.whenStable();
    fixture.detectChanges();
    expect(page.querySelector('[role="alert"]').textContent).toContain(message);
  });

  it('includes the file counts in the no-lost-files warning', async () => {
    fixture.componentRef.setInput('dataset', 'complete');
    fixture.detectChanges();
    const message = 'No lost files in dataset complete, files by jedi 10 in dataset 10';
    http.expectOne('/api/dataset_lost_file_info/?dataset=complete')
      .flush({error: message}, {status: 500, statusText: 'Internal Server Error'});
    await fixture.whenStable();
    fixture.detectChanges();
    expect(fixture.nativeElement.querySelector('[role="alert"]').textContent).toContain(message);
  });
});
