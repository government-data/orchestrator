import { Navigate, Route, Router } from "@solidjs/router";
import type { ParentComponent } from "solid-js";
import { FlowDetail } from "./flows/FlowDetail";
import { Flows } from "./flows/Flows";
import { Import } from "./imports/Import";
import { RunDetail } from "./runs/RunDetail";
import { Runs } from "./runs/Runs";
import { Callback } from "./shell/Callback";
import { Layout } from "./shell/Layout";
import { Page } from "./shell/common";
import { t } from "./i18n";

const Shell: ParentComponent = (props) => <Layout>{props.children}</Layout>;

const NotFound = () => <Page title={t("errors.noPage")} />;

/** Every screen, under the web route `/orchestrator`. */
export const App = () => (
  <Router base="/orchestrator">
    <Route path="/auth/callback" component={Callback} />
    <Route path="/" component={Shell}>
      <Route path="/" component={() => <Navigate href="/flows" />} />
      <Route path="/flows" component={Flows} />
      <Route path="/flows/:id" component={FlowDetail} />
      <Route path="/runs" component={Runs} />
      <Route path="/runs/:id" component={RunDetail} />
      <Route path="/import" component={Import} />
      <Route path="*" component={NotFound} />
    </Route>
  </Router>
);
