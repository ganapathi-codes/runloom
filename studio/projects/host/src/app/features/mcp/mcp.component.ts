import { DatePipe } from '@angular/common';
import { HttpClient, HttpErrorResponse } from '@angular/common/http';
import { Component, DestroyRef, effect, inject, signal, untracked } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { RouterLink } from '@angular/router';
import { AuthService, injectDialogs } from '@runloom/studio-platform';
import { firstValueFrom } from 'rxjs';

interface Connection {
  id: string;
  name: string;
  project?: string;
  client?: string;
  permissions: string[];
  expires: string;
}
interface EventRow {
  actor: string;
  action: string;
  target: string;
  created_at: string;
  connection?: string;
  outcome?: string;
  commit_id?: string;
}
interface Operation {
  actor: string;
  created_at: string;
  payload: {
    connection_name: string;
    action: string;
    target: string;
    outcome: string;
    commit_id?: string;
  };
}
interface Policy {
  enabled: boolean;
  connections: Connection[];
  permissions: string[];
  events: EventRow[];
}
interface Account {
  client_id: string;
  name: string;
  status: string;
  scopes: string[];
}
type Tab = 'My connections' | 'Service accounts' | 'Audit activity';
const base = '/api/v1/studio/mcp/access/';

@Component({
  selector: 'runloom-mcp',
  imports: [FormsModule, DatePipe, RouterLink],
  templateUrl: './mcp.component.html',
  styleUrl: './mcp.component.scss',
})
export class McpComponent {
  readonly auth = inject(AuthService);
  private readonly http = inject(HttpClient);
  private readonly dialogs = injectDialogs();
  private generation = 0;
  readonly endpoint = new URL('/api/v1/mcp', location.origin).href;
  readonly policy = signal<Policy | null>(null);
  readonly activity = signal<EventRow[]>([]);
  readonly projects = signal<{ id: string; name: string }[]>([]);
  readonly accounts = signal<Account[]>([]);
  readonly busy = signal(false);
  readonly error = signal('');
  readonly token = signal('');
  readonly tab = signal<Tab>('My connections');
  name = '';
  days = 30;
  project = '';
  client = '';
  selected = new Set<string>();
  filter = '';
  day = '';

  constructor() {
    effect(() => {
      const team = this.auth.teamId(),
        org = this.auth.organization()?.id;
      const admin = this.auth.teamAdmin(),
        editor = this.auth.canEdit();
      untracked(() => {
        this.generation++;
        this.policy.set(null);
        this.activity.set([]);
        this.projects.set([]);
        this.accounts.set([]);
        this.token.set('');
        this.error.set('');
        this.busy.set(false);
        this.switchTab('My connections');
        if (team && org && editor) void this.refresh(team, org, admin);
      });
    });
    inject(DestroyRef).onDestroy(() => {
      this.generation++;
      this.token.set('');
    });
  }

  switchTab(tab: Tab) {
    this.tab.set(tab);
    this.name = this.project = this.client = '';
    this.selected = new Set();
  }

  selectAll(permissions: string[], checked: boolean) {
    this.selected = new Set(checked ? permissions : []);
  }

  private request<T>(team: string, method: string, url: string, body?: unknown) {
    return firstValueFrom(
      this.http.request<T>(method, url, { body, headers: { 'X-Runloom-Team': team } }),
    );
  }

  async refresh(
    team = this.auth.teamId(),
    org = this.auth.organization()?.id,
    admin = this.auth.teamAdmin(),
  ) {
    if (!org) return;
    const generation = ++this.generation;
    this.busy.set(true);
    this.error.set('');
    try {
      const [policy, projects, accounts, operations] = await Promise.all([
        this.request<Policy>(team, 'GET', base + 'status'),
        this.request<{ id: string; name: string }[]>(team, 'GET', '/api/v1/studio/projects'),
        admin
          ? this.request<Account[]>(
              team,
              'GET',
              '/api/v1/studio/orgs/' +
                encodeURIComponent(org) +
                '/teams/' +
                encodeURIComponent(team) +
                '/service-accounts',
            )
          : [],
        this.request<Operation[]>(team, 'GET', '/api/v1/studio/mcp/activity'),
      ]);
      if (generation !== this.generation) return;
      this.policy.set(policy);
      this.projects.set(projects);
      this.accounts.set(
        accounts.filter((a) => a.status === 'active' && a.scopes.includes('mcp:access')),
      );
      this.activity.set(
        [
          ...policy.events,
          ...operations.map((e) => ({
            ...e.payload,
            actor: e.actor,
            created_at: e.created_at,
            connection: e.payload.connection_name,
          })),
        ].sort((a, b) => b.created_at.localeCompare(a.created_at)),
      );
    } catch (e) {
      if (generation === this.generation) this.report(e);
    } finally {
      if (generation === this.generation) this.busy.set(false);
    }
  }

  private report(error: unknown) {
    this.error.set(
      error instanceof HttpErrorResponse ? error.error?.detail || error.message : String(error),
    );
  }

  private async change(method: string, path: string, body?: unknown) {
    if (this.busy()) return;
    const generation = this.generation,
      team = this.auth.teamId();
    this.busy.set(true);
    this.error.set('');
    try {
      const result = await this.request<{ token?: string } | null>(team, method, base + path, body);
      if (generation !== this.generation || team !== this.auth.teamId()) return;
      if (result?.token) this.token.set(result.token);
      if (method === 'POST') this.switchTab(this.tab());
      await this.refresh();
    } catch (e) {
      if (generation === this.generation) this.report(e);
    } finally {
      if (generation === this.generation) this.busy.set(false);
    }
  }

  async toggle() {
    const enabled = !this.policy()?.enabled,
      generation = this.generation;
    if (
      !enabled &&
      !(await this.dialogs.confirm('Revoke all your MCP tokens for this team?', {
        title: 'Disable personal MCP access?',
        confirmText: 'Disable',
        danger: true,
      }))
    )
      return;
    if (generation !== this.generation) return;
    this.token.set('');
    await this.change('PUT', 'enabled', { enabled });
  }
  create() {
    return this.change('POST', 'connections', {
      name: this.name.trim(),
      days: this.days,
      project: this.project,
      client: this.tab() === 'Service accounts' ? this.client : '',
      permissions: [...this.selected],
    });
  }
  async revoke(c: Connection) {
    const generation = this.generation;
    if (
      !(await this.dialogs.confirm('Clients using this connection will lose access.', {
        title: 'Revoke ' + c.name + '?',
        confirmText: 'Revoke',
        danger: true,
      })) ||
      generation !== this.generation
    )
      return;
    this.token.set('');
    await this.change('DELETE', 'connections/' + encodeURIComponent(c.id));
  }
  visibleConnections() {
    return (
      this.policy()?.connections.filter(
        (c) => !!c.client === (this.tab() === 'Service accounts'),
      ) || []
    );
  }

  projectName(id?: string) {
    return id ? this.projects().find((p) => p.id === id)?.name || id : 'All team projects';
  }

  shownEvents() {
    const text = this.filter.trim().toLowerCase();
    return this.activity().filter(
      (e) =>
        (!this.day || new Date(e.created_at).toLocaleDateString('en-CA') === this.day) &&
        [e.actor, e.action, e.connection, e.target, e.outcome].some((v) =>
          v?.toLowerCase().includes(text),
        ),
    );
  }
}
