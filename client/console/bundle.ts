import CardsArbiter from "../app/components/CardsArbiter.vue";

import "./screens.css";

import type { ConsoleBundleModule } from "bmo-ui/shared/console-manifest";

// The console bundle's module (bmo-ui's `docs/console-bundles.md`): the card board, a panel of the console's
// monitor screen.
const bundle: ConsoleBundleModule = {
  routes: [],
  panels: { services: CardsArbiter }
};

export default bundle;
