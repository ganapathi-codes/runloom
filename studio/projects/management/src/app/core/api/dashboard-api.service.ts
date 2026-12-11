import { Injectable, inject } from '@angular/core';
import { HttpClient } from '@angular/common/http';
import { firstValueFrom } from 'rxjs';

@Injectable({ providedIn: 'root' })
export class DashboardApi {
  private readonly http = inject(HttpClient);
  get<T>(team: string, path: string): Promise<T> {
    return firstValueFrom(
      this.http.get<T>('/api/v1/studio/' + path, { headers: { 'X-Runloom-Team': team } }),
    );
  }
  // One page of a cursor-paged list: the body and the server's cursor for the next page, if any.
  async page<T>(team: string, path: string): Promise<{ body: T; next: string }> {
    const response = await firstValueFrom(
      this.http.get<T>('/api/v1/studio/' + path, {
        headers: { 'X-Runloom-Team': team },
        observe: 'response',
      }),
    );
    return { body: response.body as T, next: response.headers.get('X-Runloom-Next-Cursor') ?? '' };
  }
  download(team: string, path: string): Promise<Blob> {
    return firstValueFrom(this.http.get('/api/v1/studio/' + path, {
      headers: { 'X-Runloom-Team': team }, responseType: 'blob',
    }));
  }
  post<T>(team: string, path: string, body: unknown): Promise<T> {
    return firstValueFrom(
      this.http.post<T>('/api/v1/studio/' + path, body, { headers: { 'X-Runloom-Team': team } }),
    );
  }
  delete(team: string, path: string): Promise<unknown> {
    return firstValueFrom(
      this.http.delete('/api/v1/studio/' + path, { headers: { 'X-Runloom-Team': team } }),
    );
  }
}
