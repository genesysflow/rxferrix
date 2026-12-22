import { useEffect, useState } from "react";
import { useAuthActions, useRxFerrixAuth } from "@rxferrix/react";
import { AuthScreen } from "./components/AuthScreen";
import { Chat } from "./components/Chat";
import { ErrorBoundary } from "./components/ErrorBoundary";
import { errorMessage } from "./lib";

export function App() {
  const { isLoading, isAuthenticated } = useRxFerrixAuth();
  const { handleRedirectCallback, verifyMagicLink } = useAuthActions();
  const [redirectError, setRedirectError] = useState<string | null>(null);
  const [mfaToken, setMfaToken] = useState<string | null>(null);

  // Magic links and OAuth return here with `#rxferrix_…` in the URL (or, with two-factor authentication on the
  // account, a second-factor token: the sign-in screen then asks for the code). A magic link opened while already
  // signed in isn't redeemed on its own (it would replace this session): ask first.
  useEffect(() => {
    void handleRedirectCallback().then(async (result) => {
      if (result?.type === "error") setRedirectError(errorMessage(result.error));
      if (result?.type === "mfaRequired") setMfaToken(result.mfaToken);
      const switchAccount = "Sign out and continue with the account this link is for?";
      if (result?.type === "confirmMagicLink" && window.confirm(switchAccount)) {
        const r = await verifyMagicLink(result.token).catch((e: unknown) => {
          setRedirectError(errorMessage(e));
          return null;
        });
        if (r?.mfaRequired) setMfaToken(r.mfaToken);
      }
    });
  }, [handleRedirectCallback, verifyMagicLink]);

  if (isLoading) {
    return (
      <div className="splash">
        <div className="logo">💬</div>
        <p>Connecting…</p>
      </div>
    );
  }
  if (!isAuthenticated) return <AuthScreen initialError={redirectError} initialMfaToken={mfaToken} />;
  return (
    <ErrorBoundary
      fallback={(error, reset) => (
        <div className="splash">
          <p role="alert">{errorMessage(error)}</p>
          <button className="btn" onClick={reset}>
            Try again
          </button>
        </div>
      )}
    >
      <Chat />
    </ErrorBoundary>
  );
}
