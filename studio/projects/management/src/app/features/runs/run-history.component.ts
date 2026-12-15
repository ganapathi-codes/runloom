import { CommonModule } from '@angular/common';
import {
  ChangeDetectorRef,
  Component,
  Input,
  OnChanges,
  OnDestroy,
  inject,
  ElementRef,
  ViewChild,
} from '@angular/core';
import { ExecutionTimelineComponent } from './components/execution-timeline/execution-timeline.component';
import { FormsModule } from '@angular/forms';
import { TableAction, Notice, WorkspaceBridge } from '@runloom/studio-platform';
import { DashboardApi } from '../../core/api/dashboard-api.service';
import { errorMessage, sorted } from '../../shared/utils/dashboard-data';
import { duration, isTest, runStatus, runStatuses, runTagFields, runTags } from './utils/run-history.utils';
import type { RunCounts, RunHistory, RunRecord } from './models/run.models';

@Component({
  selector: 'runloom-run-history',
  imports: [TableAction, CommonModule, FormsModule, Notice, ExecutionTimelineComponent],
  templateUrl: './run-history.component.html',
  styleUrls: ['../../shared/styles/dashboard.scss', './run-history.component.scss'],
})
export class RunHistoryDashboard implements OnChanges, OnDestroy {
  @Input() teamId = '';
  @Input() canTerminate = false;
  private readonly api = inject(DashboardApi);
  private readonly cd = inject(ChangeDetectorRef);
  @ViewChild('detailsDialog') private detailsDialog?: ElementRef<HTMLDialogElement>;
  readonly bridge = inject(WorkspaceBridge);
  private generation = 0;
  private detailGeneration = 0;
  private requestGeneration = 0;
  private countsGeneration = 0;
  private detailTimer?: ReturnType<typeof setTimeout>;
  private searchTimer?: ReturnType<typeof setTimeout>;
  // Cursor of each page visited, newest first ('' is page 1), so Previous re-reads the same page.
  private cursors = [''];
  // The server's cursor for the page after the one shown; empty on the last page.
  private nextCursor = '';
  tagKey = '';
  tagValue = '';
  readonly tagFields = runTagFields;
  readonly tagsOf = runTags;
  runs: RunRecord[] = [];
  detail?: RunHistory;
  selectedId = '';
  search = '';
  workflow = '';
  status = '';
  classification = '';
  from = '';
  to = '';
  busy = false;
  detailBusy = false;
  downloading = false;
  downloadMessage = '';
  terminationOpen = false;
  terminationBusy = false;
  terminationReason = '';
  terminationMessage = '';
  private terminationGeneration = 0;
  private downloadGeneration = 0;
  error = '';
  detailError = '';
  refreshed = '';
  sort: 'started' | 'workflow' | 'status' | 'duration' = 'started';
  ascending = false;
  readonly pageSize = 10;
  page = 0;
  // Totals for every run matching the filters, from the server; null until loaded.
  counts: RunCounts | null = null;
  // State of the latest Next or Previous fetch, shown beside the page buttons where the user clicked.
  pageLoad: '' | 'loading' | 'failed' = '';
  readonly statuses = runStatuses;
  readonly statusOf = runStatus;
  readonly testRun = isTest;
  private definitions: string[] = [];
  get workflows(): string[] {
    return [...new Set([...this.definitions, ...this.runs.map((r) => r.definition_id)])].sort();
  }
  get rows(): RunRecord[] {
    return sorted(
      this.runs,
      (r) =>
        this.sort === 'workflow'
          ? r.definition_id
          : this.sort === 'status'
            ? runStatus(r)
            : this.sort === 'duration'
              ? duration(r)
              : r.created_at,
      this.ascending,
    );
  }
  get hasNext(): boolean {
    return Boolean(this.nextCursor);
  }
  get pageLabel(): string {
    const pages = this.counts && !this.counts.capped ? Math.ceil(this.counts.total / this.pageSize) : 0;
    return pages > this.page ? `Page ${this.page + 1} of ${pages}` : `Page ${this.page + 1}`;
  }
  get pageLoadMessage(): string {
    return this.pageLoad === 'loading'
      ? 'Loading runs…'
      : this.pageLoad === 'failed'
        ? 'Couldn’t load this page. Select Next runs or Previous runs to try again.'
        : '';
  }
  total(value: number | undefined): string {
    return value === undefined ? '—' : value + (this.counts?.capped ? '+' : '');
  }
  nextPage(): void {
    if (this.nextCursor) void this.load(this.page + 1);
  }
  previousPage(): void {
    // The filters are unchanged, so the totals are too: don't rerun the costly count.
    if (this.page) void this.load(this.page - 1, false);
  }
  setSort(sort: typeof this.sort): void {
    this.ascending = this.sort === sort ? !this.ascending : ['workflow', 'status'].includes(sort);
    this.sort = sort;
  }
  ariaSort(sort: typeof this.sort): string {
    return this.sort === sort ? (this.ascending ? 'ascending' : 'descending') : 'none';
  }
  resetFilters(reload = true): void {
    this.search = '';
    this.tagKey = '';
    this.tagValue = '';
    this.workflow = '';
    this.status = '';
    this.classification = '';
    this.from = '';
    this.to = '';
    if (reload) this.searchChanged();
  }
  // Every filter is applied by the server, so a change reloads page 1 (typing is debounced).
  searchChanged(): void {
    clearTimeout(this.searchTimer);
    this.requestGeneration++;
    this.resetPages();
    this.busy = true;
    this.searchTimer = setTimeout(() => void this.load(), 300);
  }
  // Drops the rows, totals and cursors of the previous filters or team, so none of them reaches the next request.
  private resetPages(): void {
    this.countsGeneration++;
    this.runs = [];
    this.counts = null;
    this.page = 0;
    this.cursors = [''];
    this.nextCursor = '';
    this.pageLoad = '';
  }
  filterTag(key: string, value: string): void {
    this.tagKey = key;
    this.tagValue = value;
    this.searchChanged();
  }
  ngOnChanges(): void {
    this.close();
    this.generation++;
    this.resetPages();
    this.definitions = [];
    this.busy = false;
    this.error = '';
    this.refreshed = '';
    clearTimeout(this.searchTimer);
    this.resetFilters(false);
    void this.load();
    void this.loadDefinitions();
  }
  ngOnDestroy(): void {
    this.resetDownload();
    clearTimeout(this.detailTimer);
    clearTimeout(this.searchTimer);
    this.requestGeneration++;
    this.generation++;
    this.detailGeneration++;
  }
  // The Workflow filter lists every team workflow, not only those on the current page.
  private async loadDefinitions(): Promise<void> {
    const generation = this.generation;
    try {
      const definitions = await this.api.get<{ id: string }[]>(this.teamId, 'definitions');
      if (generation === this.generation) this.definitions = definitions.map((d) => d.id);
    } catch {
      // The filter still lists the workflows of the runs shown.
    }
    this.cd.markForCheck();
  }
  private filterQuery(): URLSearchParams {
    if (Boolean(this.tagKey) !== Boolean(this.tagValue.trim())) {
      throw new Error('Choose a tag and enter its exact value, or clear both fields.');
    }
    const query = new URLSearchParams();
    const set = (key: string, value: string) => value && query.set(key, value);
    set('search', this.search.trim());
    set('tag_key', this.tagKey);
    set('tag_value', this.tagKey ? this.tagValue.trim() : '');
    set('definition_id', this.workflow);
    set('status', this.status);
    set('run_type', this.classification);
    set('from', this.from);
    set('to', this.to);
    return query;
  }
  // Loads one page from the server. Page 1 (and Refresh) also reloads the totals.
  async load(page = 0, counts = page === 0): Promise<void> {
    if (!this.teamId) return;
    clearTimeout(this.searchTimer);
    const generation = this.generation;
    const request = ++this.requestGeneration;
    this.busy = true;
    this.error = '';
    this.pageLoad = page === this.page ? '' : 'loading';
    try {
      const filters = this.filterQuery();
      const query = new URLSearchParams(filters);
      query.set('limit', String(this.pageSize));
      if (this.cursors[page]) query.set('cursor', this.cursors[page]);
      // Totals load on their own: the rows show as soon as they arrive, and still work if the totals fail.
      if (counts) void this.loadCounts(filters);
      const result = await this.api.page<RunRecord[]>(this.teamId, `runs?${query}`);
      if (generation !== this.generation || request !== this.requestGeneration) return;
      // Its runs left the filter since it was paged (a status changed, say): show the last page with runs.
      if (page > 0 && !result.body.length && !result.next) return await this.load(page - 1, false);
      this.runs = result.body;
      this.page = page;
      this.nextCursor = result.next;
      this.cursors = [...this.cursors.slice(0, page + 1), ...(result.next ? [result.next] : [])];
      this.refreshed = new Date().toISOString();
      this.pageLoad = '';
      if (this.selectedId) await this.open(this.selectedId);
    } catch (e) {
      if (generation === this.generation && request === this.requestGeneration) {
        this.error = errorMessage(e);
        this.pageLoad = page === this.page ? '' : 'failed';
      }
    } finally {
      if (generation === this.generation && request === this.requestGeneration) this.busy = false;
      this.cd.markForCheck();
    }
  }
  // Only a successful count for this refresh can supply totals and a page count.
  private async loadCounts(filters: URLSearchParams): Promise<void> {
    const generation = this.generation;
    const request = ++this.countsGeneration;
    this.counts = null;
    try {
      const counts = await this.api.get<RunCounts>(this.teamId, `run-counts?${filters}`);
      if (generation === this.generation && request === this.countsGeneration) this.counts = counts;
    } catch {
      // Leave the totals unavailable. Rows and cursor navigation still work.
    }
    this.cd.markForCheck();
  }
  async open(id: string): Promise<void> {
    clearTimeout(this.detailTimer);
    const generation = this.generation,
      detailGeneration = ++this.detailGeneration;
    const reveal = this.selectedId !== id;
    this.selectedId = id;
    if (reveal) { this.detail = undefined; this.resetDownload(); this.resetTermination(); }
    this.detailError = '';
    this.detailBusy = true;
    const dialog = this.detailsDialog?.nativeElement;
    if (dialog && !dialog.open) dialog.showModal();
    this.cd.markForCheck();
    try {
      const detail = await this.api.get<RunHistory>(
        this.teamId,
        `runs/${encodeURIComponent(id)}/history?trace=true`,
      );
      if (generation === this.generation && detailGeneration === this.detailGeneration) {
        this.detail = detail;
        if (detail.run.temporal_status === 'running') {
          this.detailTimer = setTimeout(() => void this.open(id), 5000);
        }
      }
    } catch (e) {
      if (generation === this.generation && detailGeneration === this.detailGeneration)
        this.detailError = errorMessage(e);
    } finally {
      if (generation === this.generation && detailGeneration === this.detailGeneration)
        this.detailBusy = false;
      this.cd.markForCheck();
    }
  }
  private resetDownload(): void {
    this.downloadGeneration++;
    this.downloading = false;
    this.downloadMessage = '';
  }
  async downloadFiles(): Promise<void> {
    if (this.downloading || !this.detail) return;
    const run = this.detail.run;
    const generation = ++this.downloadGeneration;
    this.downloading = true;
    this.downloadMessage = '';
    try {
      const data = await this.api.download(this.teamId, `runs/${encodeURIComponent(run.workflow_id)}/files.zip`);
      if (generation !== this.downloadGeneration) return;
      const url = URL.createObjectURL(data);
      const link = document.createElement('a');
      link.href = url;
      link.download = 'run-' + run.temporal_run_id + '-files.zip';
      link.click();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
    } catch (error) {
      const failure = error as { error?: Blob };
      let message = 'Could not download the run files. Try again.';
      if (failure.error instanceof Blob) {
        try { message = JSON.parse(await failure.error.text()).detail || message; } catch { /* Keep the fallback for network errors. */ }
      }
      if (generation === this.downloadGeneration) this.downloadMessage = message;
    } finally {
      if (generation === this.downloadGeneration) this.downloading = false;
      this.cd.markForCheck();
    }
  }
  private resetTermination(): void {
    this.terminationGeneration++;
    this.terminationOpen = false;
    this.terminationBusy = false;
    this.terminationReason = '';
    this.terminationMessage = '';
  }
  async terminate(): Promise<void> {
    const run = this.detail?.run;
    const reason = this.terminationReason.trim();
    if (!this.canTerminate || !this.terminationOpen || this.terminationBusy || !reason ||
        !run?.temporal_run_id || run.temporal_status !== 'running') return;
    const generation = ++this.terminationGeneration;
    this.terminationBusy = true;
    this.terminationMessage = '';
    try {
      await this.api.post(this.teamId, `runs/${encodeURIComponent(run.workflow_id)}/terminate`, {
        temporal_run_id: run.temporal_run_id, reason,
      });
      if (generation !== this.terminationGeneration) return;
      this.terminationOpen = false;
      this.terminationReason = '';
      this.terminationMessage = 'Run terminated.';
      await this.load(this.page, true);
    } catch (error) {
      if (generation !== this.terminationGeneration) return;
      this.terminationMessage = errorMessage(error);
      await this.open(run.workflow_id);
    } finally {
      if (generation === this.terminationGeneration) this.terminationBusy = false;
      this.cd.markForCheck();
    }
  }
  close(): void {
    this.resetTermination();
    this.resetDownload();
    this.detailsDialog?.nativeElement.close();
    clearTimeout(this.detailTimer);
    this.detailGeneration++;
    this.selectedId = '';
    this.detail = undefined;
    this.detailError = '';
    this.detailBusy = false;
  }
  durationLabel(run: RunRecord): string {
    const ms = duration(run);
    return ms < 0
      ? '—'
      : ms < 1000
        ? ms + ' ms'
        : ms < 60000
          ? (ms / 1000).toFixed(1) + ' s'
          : (ms / 60000).toFixed(1) + ' min';
  }
  tone(run: RunRecord): string {
    return ['failed', 'timedout', 'timed_out'].includes(run.temporal_status)
      ? 'danger'
      : run.temporal_status === 'completed'
        ? 'success'
        : run.temporal_status === 'running'
          ? 'warning'
          : '';
  }
}
