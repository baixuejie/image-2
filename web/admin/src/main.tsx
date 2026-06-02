import React, { FormEvent, useEffect, useMemo, useState } from 'react';
import { createRoot } from 'react-dom/client';
import { BookOpen, KeyRound, LogOut, RefreshCw, ScrollText, Settings, ShieldCheck, UserPlus } from 'lucide-react';
import { api, ApiUser, Guide, LogEntry, RuntimeSettings, UserProfilePayload } from './api';
import './styles.css';

type View = 'guide' | 'login' | 'users' | 'logs' | 'settings';

function routeToView(): View {
  const path = window.location.pathname.replace(/\/$/, '');
  if (path === '/admin' || path.endsWith('/login')) return 'login';
  if (path.endsWith('/users')) return 'users';
  if (path.endsWith('/logs')) return 'logs';
  if (path.endsWith('/settings')) return 'settings';
  if (path.endsWith('/guide')) return 'guide';
  return 'login';
}

function navigate(view: View) {
  const target = view === 'login' ? '/admin' : `/admin/${view}`;
  window.history.pushState(null, '', target);
  window.dispatchEvent(new PopStateEvent('popstate'));
}

function App() {
  const [view, setView] = useState<View>(routeToView());
  const [authenticated, setAuthenticated] = useState(false);

  useEffect(() => {
    const onPop = () => setView(routeToView());
    window.addEventListener('popstate', onPop);
    return () => window.removeEventListener('popstate', onPop);
  }, []);

  useEffect(() => {
    api.session().then((s) => setAuthenticated(s.authenticated)).catch(() => setAuthenticated(false));
  }, []);

  useEffect(() => {
    if ((view === 'users' || view === 'logs' || view === 'settings') && !authenticated) {
      navigate('login');
    }
  }, [authenticated, view]);

  if (view === 'guide') {
    return <GuidePage />;
  }

  if (view === 'login') {
    return <LoginPage onLogin={() => setAuthenticated(true)} />;
  }

  return (
    <div className="shell">
      <aside className="sidebar">
        <div className="brand">
          <ShieldCheck size={22} />
          <span>image-2 {'\u7ba1\u7406\u53f0'}</span>
        </div>
        <nav>
          <button className={view === 'users' ? 'active' : ''} onClick={() => navigate(authenticated ? 'users' : 'login')}>
            <KeyRound size={18} /> {'\u7528\u6237\u7ef4\u62a4'}
          </button>
          <button className={view === 'logs' ? 'active' : ''} onClick={() => navigate(authenticated ? 'logs' : 'login')}>
            <ScrollText size={18} /> {'\u65e5\u5fd7\u67e5\u770b'}
          </button>
          <button className={view === 'settings' ? 'active' : ''} onClick={() => navigate(authenticated ? 'settings' : 'login')}>
            <Settings size={18} /> {'\u7cfb\u7edf\u8bbe\u7f6e'}
          </button>
        </nav>
        <div className="sidebar-footer">
          <LogoutButton onLogout={() => setAuthenticated(false)} />
        </div>
      </aside>
      <main className="content">
        {view === 'users' && authenticated && <UsersPage />}
        {view === 'logs' && authenticated && <LogsPage />}
        {view === 'settings' && authenticated && <SettingsPage />}
      </main>
    </div>
  );
}

function LogoutButton({ onLogout }: { onLogout: () => void }) {
  return (
    <button
      onClick={() => {
        api.logout().finally(() => {
          onLogout();
          navigate('login');
        });
      }}
    >
      <LogOut size={18} /> {'\u9000\u51fa'}
    </button>
  );
}

function GuidePage() {
  const [guide, setGuide] = useState<Guide | null>(null);
  useEffect(() => {
    api.guide().then(setGuide);
  }, []);
  const docs = guide?.docs ?? [];
  const errors = guide?.errors ?? [];
  return (
    <main className="public-page">
      <div className="public-topbar">
        <button onClick={() => navigate('login')}>{'\u8fd4\u56de\u767b\u5f55'}</button>
      </div>
      <section className="public-content guide-doc">
        <div className="page-head">
          <h1>{guide?.title ?? 'Images API \u96c6\u6210\u6307\u5bfc'}</h1>
          <p>{guide?.subtitle ?? '\u9762\u5411\u4e1a\u52a1\u63a5\u5165\u65b9\u7684\u5f02\u6b65\u56fe\u7247\u751f\u6210\u63a5\u53e3\u6587\u6863\u3002'}</p>
        </div>
        <div className="guide-layout">
          <aside className="guide-toc">
            <div className="toc-title">{'\u76ee\u5f55'}</div>
            {docs.map((doc) => (
              <a key={doc.id} href={`#${doc.id}`}>{doc.title}</a>
            ))}
            <a href="#errors">{'\u9519\u8bef\u7801'}</a>
          </aside>
          <div className="guide-main">
            {docs.map((doc) => (
              <article className="doc-section" id={doc.id} key={doc.id}>
                <div className="doc-heading">
                  <h2>{doc.title}</h2>
                  {doc.method && doc.path && (
                    <span className="endpoint">
                      <b>{doc.method}</b>
                      <code>{doc.path}</code>
                    </span>
                  )}
                </div>
                <p>{doc.body}</p>
                {doc.items && doc.items.length > 0 && (
                  <ul>
                    {doc.items.map((item) => <li key={item}>{item}</li>)}
                  </ul>
                )}
                {doc.code && <pre className="doc-code">{doc.code}</pre>}
              </article>
            ))}
            <article className="doc-section" id="errors">
              <div className="doc-heading">
                <h2>{'\u9519\u8bef\u7801'}</h2>
              </div>
              <p>{'\u63a5\u53e3\u9519\u8bef\u54cd\u5e94\u7edf\u4e00\u4e3a JSON\uff1a'}<code>{'{"error":{"type":"invalid_request_error","code":"invalid_prompt","message":"prompt is required.","param":"prompt"}}'}</code>{'\u3002\u4efb\u52a1\u6267\u884c\u5931\u8d25\u65f6\uff0c\u9519\u8bef\u8be6\u60c5\u4f1a\u51fa\u73b0\u5728\u4efb\u52a1\u67e5\u8be2\u7ed3\u679c\u7684 '}<code>error_payload</code>{' \u4e2d\u3002'}</p>
              <div className="doc-table-wrap">
                <table className="error-table">
                  <thead>
                    <tr>
                      <th>HTTP</th>
                      <th>error.code</th>
                      <th>{'\u7c7b\u578b'}</th>
                      <th>{'\u8bf4\u660e'}</th>
                      <th>{'\u5904\u7406\u5efa\u8bae'}</th>
                    </tr>
                  </thead>
                  <tbody>
                    {errors.map((item) => (
                      <tr key={`${item.http_status}-${item.code}`}>
                        <td>{item.http_status}</td>
                        <td><code>{item.code}</code></td>
                        <td><code>{item.type}</code></td>
                        <td>{item.description}</td>
                        <td>{item.action}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </article>
          </div>
        </div>
      </section>
    </main>
  );
}

function LoginPage({ onLogin }: { onLogin: () => void }) {
  const [username, setUsername] = useState('admin');
  const [password, setPassword] = useState('');
  const [error, setError] = useState('');

  async function submit(e: FormEvent) {
    e.preventDefault();
    setError('');
    try {
      await api.login(username, password);
      onLogin();
      navigate('users');
    } catch {
      setError('\u8d26\u53f7\u6216\u5bc6\u7801\u4e0d\u6b63\u786e');
    }
  }

  return (
    <main className="login-page">
      <div className="public-topbar">
        <button onClick={() => navigate('guide')}>
          <BookOpen size={17} /> {'\u96c6\u6210\u6307\u5bfc'}
        </button>
      </div>
      <section className="login-wrap">
        <form className="login-panel" onSubmit={submit}>
          <h1>{'\u7ba1\u7406\u5458\u767b\u5f55'}</h1>
          <label>
            {'\u8d26\u53f7'}
            <input value={username} onChange={(e) => setUsername(e.target.value)} />
          </label>
          <label>
            {'\u5bc6\u7801'}
            <input type="password" value={password} onChange={(e) => setPassword(e.target.value)} />
          </label>
          {error && <div className="error">{error}</div>}
          <button className="primary" type="submit">
            {'\u767b\u5f55'}
          </button>
        </form>
      </section>
    </main>
  );
}

function UsersPage() {
  const [users, setUsers] = useState<ApiUser[]>([]);
  const [form, setForm] = useState<UserProfilePayload>({
    name: '',
    username: '',
    email: '',
    display_name: '',
    organization: '',
    phone: '',
    remark: '',
    rate_limit_rpm: 600,
    rate_limit_rps: 5,
  });
  const [apiKey, setApiKey] = useState('');
  const [editingID, setEditingID] = useState<number | null>(null);
  const [editForm, setEditForm] = useState<UserProfilePayload | null>(null);
  const [message, setMessage] = useState('');
  const [error, setError] = useState('');

  async function load() {
    const res = await api.users();
    setUsers(res.users);
  }

  useEffect(() => {
    load();
  }, []);

  async function create(e: FormEvent) {
    e.preventDefault();
    setMessage('');
    setError('');
    try {
      await api.createUser({ ...form, api_key: apiKey });
      setMessage('\u4e0a\u6e38 API Key \u5df2\u6dfb\u52a0\uff0c\u7cfb\u7edf\u4e0d\u4f1a\u5728\u5217\u8868\u4e2d\u56de\u663e\u660e\u6587\u3002');
      setForm(emptyUserForm());
      setApiKey('');
      await load();
    } catch {
      setError('\u65b0\u589e\u7528\u6237\u5931\u8d25\uff0c\u8bf7\u68c0\u67e5\u7528\u6237\u540d\u3001\u90ae\u7bb1\u548c\u4e0a\u6e38 API Key\u3002');
    }
  }

  function startEdit(user: ApiUser) {
    setMessage('');
    setError('');
    setEditingID(user.ID);
    setEditForm(userToPayload(user));
  }

  async function submitEdit(e: FormEvent) {
    e.preventDefault();
    if (editingID == null || editForm == null) return;
    setMessage('');
    setError('');
    try {
      await api.updateUser(editingID, editForm);
      setMessage('\u7528\u6237\u4fe1\u606f\u5df2\u4fdd\u5b58\u3002');
      setEditingID(null);
      setEditForm(null);
      await load();
    } catch {
      setError('\u4fdd\u5b58\u7528\u6237\u4fe1\u606f\u5931\u8d25\uff0c\u8bf7\u68c0\u67e5\u7528\u6237\u540d\u3001\u90ae\u7bb1\u548c\u9650\u6d41\u6570\u503c\u3002');
    }
  }

  return (
    <section>
      <div className="page-head row">
        <div>
          <h1>{'\u7528\u6237\u7ef4\u62a4'}</h1>
          <p>{'\u7ef4\u62a4\u53ef\u7528\u7684\u4e0a\u6e38 API Key\uff0cworker \u8c03\u7528\u4e0a\u6e38\u65f6\u4f1a\u4f7f\u7528\u5df2\u542f\u7528\u7684 Key\u3002'}</p>
        </div>
        <button onClick={load}>
          <RefreshCw size={17} /> {'\u5237\u65b0'}
        </button>
      </div>
      <form className="user-form" onSubmit={create}>
        <label>
          {'\u7528\u6237\u540d'}
          <input value={form.username} onChange={(e) => setForm({ ...form, username: e.target.value })} required />
        </label>
        <label>
          {'\u90ae\u7bb1'}
          <input type="email" value={form.email} onChange={(e) => setForm({ ...form, email: e.target.value })} />
        </label>
        <label>
          {'\u663e\u793a\u540d\u79f0'}
          <input value={form.display_name} onChange={(e) => setForm({ ...form, display_name: e.target.value, name: e.target.value || form.username })} />
        </label>
        <label>
          {'\u7ec4\u7ec7'}
          <input value={form.organization} onChange={(e) => setForm({ ...form, organization: e.target.value })} />
        </label>
        <label>
          {'\u7535\u8bdd'}
          <input value={form.phone} onChange={(e) => setForm({ ...form, phone: e.target.value })} />
        </label>
        <label>
          {'\u4e0a\u6e38 API Key'}
          <input value={apiKey} onChange={(e) => setApiKey(e.target.value)} required />
        </label>
        <label>
          RPM
          <input type="number" min="1" value={form.rate_limit_rpm} onChange={(e) => setForm({ ...form, rate_limit_rpm: Number(e.target.value) })} />
        </label>
        <label>
          RPS
          <input type="number" min="1" value={form.rate_limit_rps} onChange={(e) => setForm({ ...form, rate_limit_rps: Number(e.target.value) })} />
        </label>
        <label className="wide">
          {'\u5907\u6ce8'}
          <input value={form.remark} onChange={(e) => setForm({ ...form, remark: e.target.value })} />
        </label>
        <button className="primary" type="submit">
          <UserPlus size={17} /> {'\u65b0\u589e'}
        </button>
      </form>
      {message && <div className="notice">{message}</div>}
      {error && <div className="error panel-error">{error}</div>}
      <table>
        <thead>
          <tr>
            <th>ID</th>
            <th>{'\u7528\u6237'}</th>
            <th>{'\u8054\u7cfb'}</th>
            <th>{'\u7ec4\u7ec7'}</th>
            <th>{'\u5907\u6ce8'}</th>
            <th>Key Hash</th>
            <th>{'\u9650\u6d41'}</th>
            <th>{'\u72b6\u6001'}</th>
            <th>{'\u521b\u5efa\u65f6\u95f4'}</th>
            <th>{'\u64cd\u4f5c'}</th>
          </tr>
        </thead>
        <tbody>
          {users.map((user) => (
            <React.Fragment key={user.ID}>
              <tr>
                <td>{user.ID}</td>
                <td>
                  <div className="cell-title">{user.Username || user.Name}</div>
                  <div className="cell-sub">{user.DisplayName || user.Name}</div>
                </td>
                <td>
                  <div>{user.Email || '-'}</div>
                  <div className="cell-sub">{user.Phone || '-'}</div>
                </td>
                <td>{user.Organization || '-'}</td>
                <td className="remark-cell">{user.Remark || '-'}</td>
                <td className="mono">{user.KeyHash.slice(0, 16)}...</td>
                <td>{user.RateLimitRPM}/{user.RateLimitRPS}</td>
                <td><span className={user.Enabled ? 'badge good' : 'badge'}>{user.Enabled ? '\u542f\u7528' : '\u505c\u7528'}</span></td>
                <td>{formatTime(user.CreatedAt)}</td>
                <td>
                  <div className="action-row">
                    <button onClick={() => startEdit(user)}>{'\u7f16\u8f91'}</button>
                    <button onClick={async () => { await api.setUserEnabled(user.ID, !user.Enabled); await load(); }}>
                      {user.Enabled ? '\u505c\u7528' : '\u542f\u7528'}
                    </button>
                  </div>
                </td>
              </tr>
              {editingID === user.ID && editForm && (
                <tr className="edit-row">
                  <td colSpan={10}>
                    <form className="user-form compact" onSubmit={submitEdit}>
                      <label>
                        {'\u7528\u6237\u540d'}
                        <input value={editForm.username} onChange={(e) => setEditForm({ ...editForm, username: e.target.value })} required />
                      </label>
                      <label>
                        {'\u90ae\u7bb1'}
                        <input type="email" value={editForm.email} onChange={(e) => setEditForm({ ...editForm, email: e.target.value })} />
                      </label>
                      <label>
                        {'\u663e\u793a\u540d\u79f0'}
                        <input value={editForm.display_name} onChange={(e) => setEditForm({ ...editForm, display_name: e.target.value, name: e.target.value || editForm.username })} />
                      </label>
                      <label>
                        {'\u7ec4\u7ec7'}
                        <input value={editForm.organization} onChange={(e) => setEditForm({ ...editForm, organization: e.target.value })} />
                      </label>
                      <label>
                        {'\u7535\u8bdd'}
                        <input value={editForm.phone} onChange={(e) => setEditForm({ ...editForm, phone: e.target.value })} />
                      </label>
                      <label>
                        RPM
                        <input type="number" min="1" value={editForm.rate_limit_rpm} onChange={(e) => setEditForm({ ...editForm, rate_limit_rpm: Number(e.target.value) })} />
                      </label>
                      <label>
                        RPS
                        <input type="number" min="1" value={editForm.rate_limit_rps} onChange={(e) => setEditForm({ ...editForm, rate_limit_rps: Number(e.target.value) })} />
                      </label>
                      <label className="wide">
                        {'\u5907\u6ce8'}
                        <input value={editForm.remark} onChange={(e) => setEditForm({ ...editForm, remark: e.target.value })} />
                      </label>
                      <button className="primary" type="submit">{'\u4fdd\u5b58'}</button>
                      <button type="button" onClick={() => { setEditingID(null); setEditForm(null); }}>{'\u53d6\u6d88'}</button>
                    </form>
                  </td>
                </tr>
              )}
            </React.Fragment>
          ))}
        </tbody>
      </table>
    </section>
  );
}

function emptyUserForm(): UserProfilePayload {
  return {
    name: '',
    username: '',
    email: '',
    display_name: '',
    organization: '',
    phone: '',
    remark: '',
    rate_limit_rpm: 600,
    rate_limit_rps: 5,
  };
}

function userToPayload(user: ApiUser): UserProfilePayload {
  return {
    name: user.Name || user.DisplayName || user.Username,
    username: user.Username || user.Name,
    email: user.Email || '',
    display_name: user.DisplayName || user.Name || '',
    organization: user.Organization || '',
    phone: user.Phone || '',
    remark: user.Remark || '',
    rate_limit_rpm: user.RateLimitRPM,
    rate_limit_rps: user.RateLimitRPS,
  };
}

function LogsPage() {
  const [logs, setLogs] = useState<LogEntry[]>([]);
  const [level, setLevel] = useState('');
  const [q, setQ] = useState('');

  const filtered = useMemo(() => logs, [logs]);

  async function load() {
    const res = await api.logs({ level, q, limit: 500 });
    setLogs(res.logs ?? []);
  }

  useEffect(() => {
    load();
  }, []);

  return (
    <section>
      <div className="page-head row">
        <div>
          <h1>{'\u65e5\u5fd7\u67e5\u770b'}</h1>
          <p>{'\u5c55\u793a\u670d\u52a1\u542f\u52a8\u540e\u7684\u5185\u5b58\u65e5\u5fd7\uff0c\u670d\u52a1\u91cd\u542f\u540e\u4f1a\u6e05\u7a7a\u3002'}</p>
        </div>
        <button onClick={load}>
          <RefreshCw size={17} /> {'\u5237\u65b0'}
        </button>
      </div>
      <div className="toolbar">
        <label>
          {'\u7ea7\u522b'}
          <select value={level} onChange={(e) => setLevel(e.target.value)}>
            <option value="">{'\u5168\u90e8'}</option>
            <option value="info">info</option>
            <option value="warn">warn</option>
            <option value="error">error</option>
          </select>
        </label>
        <label>
          {'\u5173\u952e\u8bcd'}
          <input value={q} onChange={(e) => setQ(e.target.value)} />
        </label>
        <button onClick={load}>{'\u5e94\u7528\u7b5b\u9009'}</button>
      </div>
      <div className="log-list">
        {filtered.map((entry, index) => (
          <pre key={`${entry.time}-${index}`}>{entry.line}</pre>
        ))}
      </div>
    </section>
  );
}

function SettingsPage() {
  const [settings, setSettings] = useState<RuntimeSettings>({
    upstream_base_url: '',
    upstream_concurrency_limit: 1,
    image_retention_days: 3,
  });
  const [message, setMessage] = useState('');
  const [error, setError] = useState('');

  async function load() {
    setError('');
    const res = await api.settings();
    setSettings(res);
  }

  useEffect(() => {
    load().catch(() => setError('\u8bfb\u53d6\u8bbe\u7f6e\u5931\u8d25'));
  }, []);

  async function submit(e: FormEvent) {
    e.preventDefault();
    setMessage('');
    setError('');
    try {
      const res = await api.updateSettings(settings);
      setSettings(res);
      setMessage('\u8bbe\u7f6e\u5df2\u4fdd\u5b58\uff0c\u65b0\u4efb\u52a1\u548c\u6587\u4ef6\u4fdd\u7559\u7b56\u7565\u4f1a\u4f7f\u7528\u6700\u65b0\u914d\u7f6e\u3002');
    } catch {
      setError('\u4fdd\u5b58\u8bbe\u7f6e\u5931\u8d25\uff0c\u8bf7\u68c0\u67e5\u4e0a\u6e38\u5730\u5740\u3001\u5e76\u53d1\u9650\u5236\u548c\u56fe\u7247\u4fdd\u7559\u5929\u6570\u3002');
    }
  }

  return (
    <section>
      <div className="page-head row">
        <div>
          <h1>{'\u7cfb\u7edf\u8bbe\u7f6e'}</h1>
          <p>{'\u8bbe\u7f6e\u4e0a\u6e38\u5730\u5740\u3001\u540e\u53f0\u8c03\u7528\u4e0a\u6e38\u7684\u6700\u5927\u5e76\u53d1\u6570\u548c\u751f\u6210\u56fe\u7247\u4fdd\u7559\u65f6\u95f4\u3002\u4e0a\u6e38 API Key \u5728\u7528\u6237\u7ef4\u62a4\u9875\u9762\u914d\u7f6e\u3002'}</p>
        </div>
        <button onClick={load}>
          <RefreshCw size={17} /> {'\u5237\u65b0'}
        </button>
      </div>
      <form className="settings-form" onSubmit={submit}>
        <label>
          {'\u4e0a\u6e38\u5730\u5740'}
          <input
            value={settings.upstream_base_url}
            onChange={(e) => setSettings({ ...settings, upstream_base_url: e.target.value })}
            placeholder="http://host.docker.internal:9000"
            required
          />
        </label>
        <label>
          {'\u4e0a\u6e38\u5e76\u53d1\u9650\u5236'}
          <input
            type="number"
            min="1"
            value={settings.upstream_concurrency_limit}
            onChange={(e) => setSettings({ ...settings, upstream_concurrency_limit: Number(e.target.value) })}
            required
          />
        </label>
        <label>
          {'\u56fe\u7247\u4fdd\u7559\u5929\u6570'}
          <input
            type="number"
            min="1"
            value={settings.image_retention_days}
            onChange={(e) => setSettings({ ...settings, image_retention_days: Number(e.target.value) })}
            required
          />
        </label>
        <div className="hint">{'\u8bf7\u6c42\u4f1a\u7ee7\u7eed\u8fdb\u5165 Redis \u961f\u5217\uff1b\u540e\u53f0 worker \u8c03\u7528\u4e0a\u6e38\u524d\u4f1a\u83b7\u53d6\u5e76\u53d1\u8bb8\u53ef\uff0c\u5b9e\u9645\u540c\u65f6\u8c03\u7528\u4e0a\u6e38\u7684\u4efb\u52a1\u6570\u4e0d\u4f1a\u8d85\u8fc7\u8be5\u503c\u3002\u56fe\u7247\u751f\u6210\u540e\u9ed8\u8ba4\u4fdd\u7559 3 \u5929\uff0c\u8fc7\u671f\u540e\u4e0b\u8f7d\u4f1a\u8fd4\u56de file_not_found\uff0c\u540e\u53f0\u6e05\u7406\u7a0b\u5e8f\u4f1a\u79fb\u9664\u672c\u5730\u6587\u4ef6\u3002'}</div>
        {message && <div className="notice">{message}</div>}
        {error && <div className="error">{error}</div>}
        <button className="primary" type="submit">{'\u4fdd\u5b58\u8bbe\u7f6e'}</button>
      </form>
    </section>
  );
}

function formatTime(value: string) {
  if (!value) return '';
  return new Date(value).toLocaleString();
}

createRoot(document.getElementById('root')!).render(<App />);
