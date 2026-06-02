export type Session = {
  authenticated: boolean;
};

export type GuideSection = {
  title: string;
  body: string;
};

export type GuideDoc = {
  id: string;
  title: string;
  method?: string;
  path?: string;
  body: string;
  items?: string[];
  code?: string;
};

export type GuideError = {
  http_status: number;
  type: string;
  code: string;
  description: string;
  action: string;
};

export type Guide = {
  title: string;
  subtitle?: string;
  docs?: GuideDoc[];
  errors?: GuideError[];
  sections: GuideSection[];
};

export type ApiUser = {
  ID: number;
  KeyHash: string;
  Username: string;
  Email: string;
  DisplayName: string;
  Organization: string;
  Phone: string;
  Remark: string;
  Name: string;
  RateLimitRPM: number;
  RateLimitRPS: number;
  Enabled: boolean;
  CreatedAt: string;
  UpdatedAt?: string | null;
};

export type UserProfilePayload = {
  name: string;
  username: string;
  email: string;
  display_name: string;
  organization: string;
  phone: string;
  remark: string;
  rate_limit_rpm: number;
  rate_limit_rps: number;
};

export type LogEntry = {
  time: string;
  line: string;
  level?: string;
  message?: string;
};

export type RuntimeSettings = {
  upstream_base_url: string;
  upstream_concurrency_limit: number;
  image_retention_days: number;
};

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(path, {
    credentials: 'same-origin',
    headers: {
      'Content-Type': 'application/json',
      ...(init?.headers ?? {}),
    },
    ...init,
  });
  if (!response.ok) {
    const text = await response.text();
    throw new Error(text || `HTTP ${response.status}`);
  }
  return response.json() as Promise<T>;
}

export const api = {
  guide: () => request<Guide>('/admin/api/guide'),
  session: () => request<Session>('/admin/api/session'),
  login: (username: string, password: string) =>
    request<Session>('/admin/api/login', {
      method: 'POST',
      body: JSON.stringify({ username, password }),
    }),
  logout: () => request<Session>('/admin/api/logout', { method: 'POST' }),
  users: () => request<{ users: ApiUser[] }>('/admin/api/users'),
  createUser: (payload: UserProfilePayload & { api_key: string }) =>
    request<{ user: ApiUser }>('/admin/api/users', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  updateUser: (id: number, payload: UserProfilePayload) =>
    request<{ user: ApiUser }>(`/admin/api/users/${id}`, {
      method: 'PATCH',
      body: JSON.stringify(payload),
    }),
  setUserEnabled: (id: number, enabled: boolean) =>
    request<{ user: ApiUser }>(`/admin/api/users/${id}/${enabled ? 'enable' : 'disable'}`, {
      method: 'POST',
    }),
  logs: (params: { level?: string; q?: string; limit?: number }) => {
    const query = new URLSearchParams();
    if (params.level) query.set('level', params.level);
    if (params.q) query.set('q', params.q);
    if (params.limit) query.set('limit', String(params.limit));
    return request<{ logs: LogEntry[] }>(`/admin/api/logs?${query.toString()}`);
  },
  settings: () => request<RuntimeSettings>('/admin/api/settings'),
  updateSettings: (payload: RuntimeSettings) =>
    request<RuntimeSettings>('/admin/api/settings', {
      method: 'PUT',
      body: JSON.stringify(payload),
    }),
};
