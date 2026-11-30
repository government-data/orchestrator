import { useNavigate } from "@solidjs/router";
import { createSignal, onMount, Show } from "solid-js";
import { completeSignIn, signIn } from "../auth";
import { t } from "../i18n";

/** The provider's way back: the code traded, then the page the person was on. */
export const Callback = () => {
  const navigate = useNavigate();
  const [failed, setFailed] = createSignal(false);
  onMount(async () => {
    try {
      const back = await completeSignIn(location.search);
      navigate(back.replace(/^\/orchestrator/, "") || "/", { replace: true });
    } catch {
      setFailed(true);
    }
  });
  return (
    <div class="splash">
      <Show when={failed()} fallback={<p>{t("signIn.working")}</p>}>
        <p>{t("signIn.failed")}</p>
        <button class="btn" type="button" onClick={() => void signIn("/orchestrator/")}>
          {t("signIn.again")}
        </button>
      </Show>
    </div>
  );
};
