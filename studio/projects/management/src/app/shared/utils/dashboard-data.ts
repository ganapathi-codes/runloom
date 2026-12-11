export function sorted<T>(items: T[], key: (item: T) => string | number, ascending: boolean): T[] {
  return [...items].sort((a, b) => {
    const x = key(a),
      y = key(b);
    const result =
      typeof x === 'number' && typeof y === 'number'
        ? x - y
        : String(x).localeCompare(String(y), undefined, { numeric: true });
    return ascending ? result : -result;
  });
}
export function errorMessage(error: unknown): string {
  const e = error as { error?: { detail?: string }; message?: string };
  return e?.error?.detail || e?.message || 'Unable to complete the request. Please try again.';
}
