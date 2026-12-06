import React, { useState } from 'react';
import { ChevronDown, ChevronRight, Globe, KeyRound, Lock } from 'lucide-react';
import { ApiError } from '../api/client';
import { Alert, BrandLogo, BTN_PRIMARY, BTN_SECONDARY, CARD_CLS, INPUT_CLS } from '../components/ui';
import { useI18n } from '../i18n';
import { useAuth } from '../state';

export function LoginPage() {
  const { t, locale, toggleLocale } = useI18n();
  const { login } = useAuth();
  const [token, setToken] = useState('');
  const [baseUrl, setBaseUrl] = useState('');
  const [showAdvanced, setShowAdvanced] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const onSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!token.trim()) { setError(t('login.errorEmpty')); return; }
    setBusy(true);
    setError(null);
    try {
      await login(token, baseUrl);
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) setError(t('login.errorUnauthorized'));
      else if (err instanceof ApiError) setError(err.message);
      else setError(t('login.errorNetwork'));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="relative flex min-h-screen items-center justify-center bg-bg-canvas p-4 text-text-primary">
      <button type="button" onClick={toggleLocale} className={`${BTN_SECONDARY} fixed top-4 right-4`}>
        <Globe className="h-3.5 w-3.5" />
        <span>{locale === 'zh' ? 'EN' : '中文'}</span>
      </button>

      <div className={`${CARD_CLS} w-full max-w-md p-7 space-y-6`}>
        <div className="space-y-3">
          <BrandLogo size={34} />
          <div>
            <h1 className="text-xl font-semibold tracking-tight">{t('login.title')}</h1>
            <p className="mt-1 text-sm text-text-secondary">{t('login.subtitle')}</p>
          </div>
        </div>

        <form onSubmit={(e) => void onSubmit(e)} className="space-y-4">
          <div>
            <label htmlFor="admin-token" className="mb-1.5 flex items-center gap-1.5 text-xs font-medium text-text-secondary">
              <KeyRound className="h-3.5 w-3.5 text-ember-400" />
              {t('login.tokenLabel')}
            </label>
            <input
              id="admin-token"
              type="password"
              autoFocus
              value={token}
              onChange={(e) => setToken(e.target.value)}
              placeholder={t('login.tokenPlaceholder')}
              className={`${INPUT_CLS} font-mono`}
            />
          </div>

          <div>
            <button
              type="button"
              onClick={() => setShowAdvanced((v) => !v)}
              className="inline-flex items-center gap-1 text-xs font-medium text-text-muted hover:text-text-primary cursor-pointer"
            >
              {showAdvanced ? <ChevronDown className="h-3.5 w-3.5" /> : <ChevronRight className="h-3.5 w-3.5" />}
              {t('login.advanced')}
            </button>
            {showAdvanced && (
              <div className="mt-2.5 space-y-1.5 rounded-lg border border-border-subtle bg-bg-inset p-3">
                <label htmlFor="cluster-url" className="block text-xs text-text-secondary">{t('login.baseUrlLabel')}</label>
                <input
                  id="cluster-url"
                  type="url"
                  aria-describedby="cluster-url-hint"
                  value={baseUrl}
                  onChange={(e) => setBaseUrl(e.target.value)}
                  placeholder={t('login.baseUrlPlaceholder')}
                  className={`${INPUT_CLS} font-mono text-xs`}
                />
                <p id="cluster-url-hint" className="text-[11px] text-text-muted">{t('login.baseUrlHint')}</p>
              </div>
            )}
          </div>

          {error && <Alert variant="danger">{error}</Alert>}

          <button type="submit" disabled={busy} className={`${BTN_PRIMARY} w-full py-2.5`}>
            <Lock className="h-4 w-4" />
            {busy ? t('login.connecting') : t('login.submit')}
          </button>
        </form>
      </div>
    </div>
  );
}
