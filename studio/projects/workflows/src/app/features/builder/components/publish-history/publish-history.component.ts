import { DatePipe } from '@angular/common';
import { Component, EventEmitter, Input, OnChanges, Output } from '@angular/core';
import type { DefinitionCommit, DefinitionHistory } from '../../../../core/models/workflow.types';

@Component({
  selector: 'runloom-publish-history',
  imports: [DatePipe],
  templateUrl: './publish-history.component.html',
  styleUrl: './publish-history.component.scss',
})
export class PublishHistoryComponent implements OnChanges {
  @Input({ required: true }) history!: DefinitionHistory;
  @Output() inspectVersion = new EventEmitter<number>();
  releases: { version: number; retired: boolean; commit?: DefinitionCommit }[] = [];

  ngOnChanges(): void {
    const commits = new Map(this.history.publishes?.map(commit => [commit.published_version, commit]));
    this.releases = [...this.history.published_versions]
      .sort((a, b) => b - a)
      .map(version => ({ version, retired: !!this.history.retired, commit: commits.get(version) }));
  }
}
