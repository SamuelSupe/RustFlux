import { BrowserRouter, Navigate, Route, Routes } from 'react-router-dom';
import { AppLayout } from './components/AppLayout';
import { ErrorBoundary, ToastProvider } from './components/ui';
import { I18nProvider } from './i18n';
import { ClusterPage } from './pages/ClusterPage';
import { FailuresPage } from './pages/FailuresPage';
import { LoginPage } from './pages/LoginPage';
import { OverviewPage } from './pages/OverviewPage';
import { PipelineEditorPage } from './pages/PipelineEditorPage';
import { RestorePage } from './pages/RestorePage';
import { StreamDetailPage } from './pages/StreamDetailPage';
import { StreamsPage } from './pages/StreamsPage';
import { AuthProvider, OverviewProvider, useAuth } from './state';

function ProtectedShell() {
  const { session } = useAuth();
  if (!session) return <LoginPage />;
  return (
    <OverviewProvider>
      <Routes>
        <Route element={<AppLayout />}>
          <Route index element={<OverviewPage />} />
          <Route path="cluster" element={<ClusterPage />} />
          <Route path="streams" element={<StreamsPage />} />
          <Route path="streams/:streamId" element={<StreamDetailPage />} />
          <Route path="pipelines/new" element={<PipelineEditorPage />} />
          <Route path="pipelines/:streamId/edit" element={<PipelineEditorPage />} />
          <Route path="failures" element={<FailuresPage />} />
          <Route path="restore" element={<RestorePage />} />
          <Route path="*" element={<Navigate to="/" replace />} />
        </Route>
      </Routes>
    </OverviewProvider>
  );
}

export function App() {
  return (
    <ErrorBoundary>
      <I18nProvider>
        <ToastProvider>
          <AuthProvider>
            <BrowserRouter basename="/console">
              <ProtectedShell />
            </BrowserRouter>
          </AuthProvider>
        </ToastProvider>
      </I18nProvider>
    </ErrorBoundary>
  );
}

export default App;
